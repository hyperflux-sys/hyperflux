use kvm_ioctls::VmFd;
use tracing::debug;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use crate::attached_dir::{AttachedDirSpec, AttachedDirState, validate_attached_dirs};
use crate::control::{ControlPlane, GuestStatusAction, VcpuState};
use crate::host_call::OnFixedCore;
use crate::host_tsc::{
    HostTscCalibrationError, HostTscKHz, HostTscSource, calibrated_host_tsc_khz, host_tsc_now,
};
use crate::kvm::{KvmContext, map_memory_region};
use crate::loader::{ElfLoader, LoadedElf};
use crate::memory::{MemoryRegion, finalize_binary_layout, setup_identity_page_tables};
use crate::metrics::{StartupCreateTrace, StartupElfLoadTrace};
use crate::net_backend::NetBackend;
use crate::vcpu::{VCpu, VcpuRunResult};
use crate::{Error, Result};
use hyperflux_common::{
    BOOT_CONFIG_BASE, BOOT_CONFIG_MAGIC, BOOT_CONFIG_SIZE, BOOT_CONFIG_VERSION, BOOT_INFO_ADDR,
    BOOT_INFO_FLAG_HAS_BOOT_CONFIG, BOOT_INFO_FLAG_HAS_NET_LAYOUT,
    BOOT_INFO_FLAG_NET_REGION_HOST_INIT, BOOT_INFO_FLAG_STACK_POOL_CLEAN, BootConfigArgEntry,
    BootConfigEnvEntry, BootConfigHeader, CONTROL_PLANE_BASE, CONTROL_PORT, ControlStatus,
    DEFAULT_VM_MEMORY_SIZE, GDT_ADDR, GDT_SIZE, GUEST_CODE_START, MAX_SUPPORTED_MEMORY,
    MemoryLayout, PML4_ADDR, SHUTDOWN_CODE_PANIC, SHUTDOWN_PORT, STACK_TOP, VCPU_BOOT_STACK_SIZE,
    attached_dir::ATTACHED_DIR_PORT,
    layout::{BootInfo, HUGE_PAGE_SIZE, binary_end_aligned, stack_pd_boundary, stack_pd_count},
    net::{
        NET_DEFAULT_MTU, NET_PACKET_MAX_MTU, NetRegionLayout,
        net_region_layout_with_packet_buf_size, packet_buf_size_for_mtu,
    },
    packet_default_lane_count,
};
use serde::{Deserialize, Serialize};

const GDT_NULL: u64 = 0x0000_0000_0000_0000;
const GDT_CODE64: u64 = 0x00af_9b00_0000_ffff;
const GDT_DATA64: u64 = 0x00cf_9300_0000_ffff;
const UNMANAGED_IDLE_HALT_WAKE_THRESHOLD: usize = 1024;
const UNMANAGED_IDLE_HALT_RECHECK_THRESHOLD: usize = UNMANAGED_IDLE_HALT_WAKE_THRESHOLD / 2;

#[derive(Clone)]
pub struct VmConfig {
    pub num_vcpus: usize,
    pub memory_size: u64,
    pub host_tsc: HostTscSource,
    pub net: VmNetConfig,
    pub spinning_vcpus: usize,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub config_blob: Vec<u8>,
    /// Operator-supplied read-only host directories exposed to the guest via
    /// the `attached_dir` subsystem. Empty by default; the subsystem is dormant
    /// unless at least one spec is provided.
    pub attached_dirs: Vec<AttachedDirSpec>,
}

impl Default for VmConfig {
    fn default() -> Self {
        Self {
            num_vcpus: 1,
            memory_size: DEFAULT_VM_MEMORY_SIZE,
            host_tsc: HostTscSource::Auto,
            net: VmNetConfig::default(),
            spinning_vcpus: 0,
            args: Vec::new(),
            env: Vec::new(),
            config_blob: Vec::new(),
            attached_dirs: Vec::new(),
        }
    }
}

impl VmConfig {
    pub fn with_host_tsc_khz(mut self, khz: HostTscKHz) -> Self {
        self.host_tsc = HostTscSource::Fixed(khz);
        self
    }

    pub fn resolved_host_tsc_khz(&self) -> Result<HostTscKHz> {
        resolve_host_tsc_source_with(self.host_tsc, calibrated_host_tsc_khz)
    }

    /// Enforce the `attached_dir` subsystem's VM-construction invariants
    /// (count ≤ 4, label grammar, reserved-word rejection, uniqueness).
    /// A misconfigured VM never starts.
    pub fn validate_attached_dirs(&self) -> Result<()> {
        validate_attached_dirs(&self.attached_dirs).map_err(|e| Error::InvalidConfig(e.to_string()))
    }

    pub fn validate_net(&self) -> Result<()> {
        self.net.validate()
    }

    pub fn validate_spinning_vcpus(&self) -> Result<()> {
        if self.spinning_vcpus > self.num_vcpus {
            return Err(Error::InvalidConfig(format!(
                "spinning_vcpus ({}) exceeds num_vcpus ({})",
                self.spinning_vcpus, self.num_vcpus
            )));
        }
        Ok(())
    }

    pub fn packet_lane_count(&self) -> usize {
        if self.net.mode == VmNetMode::Packet {
            packet_default_lane_count(self.num_vcpus.max(1))
        } else {
            1
        }
    }

    pub fn net_region_layout(&self) -> NetRegionLayout {
        net_region_layout_with_packet_buf_size(
            self.memory_size,
            self.packet_lane_count() as u16,
            self.net.packet_buf_size(),
        )
    }

    fn validate_dynamic_net_layout(&self, heap_start: u64) -> Result<()> {
        let layout = self.net_region_layout();
        if layout.base == 0 || layout.base.saturating_add(layout.size) != self.memory_size {
            return Err(Error::InvalidConfig(format!(
                "invalid net layout for memory_size {:#x}: base={:#x} size={:#x}",
                self.memory_size, layout.base, layout.size
            )));
        }
        if heap_start >= layout.base {
            return Err(Error::InvalidConfig(format!(
                "memory_size {:#x} leaves no heap before dynamic net region: \
                 heap_start={:#x} net_base={:#x} net_size={:#x}",
                self.memory_size, heap_start, layout.base, layout.size
            )));
        }
        Ok(())
    }
}

fn ipv4_to_string(addr: u32) -> String {
    format!(
        "{}.{}.{}.{}",
        (addr >> 24) & 0xff,
        (addr >> 16) & 0xff,
        (addr >> 8) & 0xff,
        addr & 0xff
    )
}

fn mac_to_string(mac: [u8; 6]) -> String {
    format!(
        "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
        mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]
    )
}

fn effective_boot_env(config: &VmConfig) -> Vec<(String, String)> {
    let mut env = Vec::new();
    match config.net.mode {
        VmNetMode::Disabled => {
            env.push(("HYPERFLUX_NET_MODE".to_string(), "disabled".to_string()));
        }
        VmNetMode::Packet => {
            env.push(("HYPERFLUX_NET_MODE".to_string(), "packet".to_string()));
            env.push((
                "HYPERFLUX_NET_IPV4".to_string(),
                ipv4_to_string(config.net.ipv4),
            ));
            env.push((
                "HYPERFLUX_NET_NETMASK".to_string(),
                ipv4_to_string(config.net.netmask),
            ));
            env.push((
                "HYPERFLUX_NET_GATEWAY".to_string(),
                ipv4_to_string(config.net.gateway),
            ));
            env.push((
                "HYPERFLUX_NET_MAC".to_string(),
                mac_to_string(config.net.mac),
            ));
            env.push((
                "HYPERFLUX_NET_MTU".to_string(),
                config.net.effective_mtu().to_string(),
            ));
            env.push((
                "HYPERFLUX_NET_JUMBO".to_string(),
                if config.net.effective_mtu() > NET_DEFAULT_MTU {
                    "1".to_string()
                } else {
                    "0".to_string()
                },
            ));
        }
    }
    if config.spinning_vcpus > 0 {
        env.push((
            "HYPERFLUX_SPINNING_VCPUS".to_string(),
            config.spinning_vcpus.to_string(),
        ));
    }
    env.extend(config.env.iter().cloned());
    env
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum VmNetMode {
    #[default]
    Disabled,
    Packet,
}

impl From<VmNetMode> for hyperflux_common::net::NetMode {
    fn from(value: VmNetMode) -> Self {
        match value {
            VmNetMode::Disabled => Self::Disabled,
            VmNetMode::Packet => Self::Packet,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VmNetJumboFrame {
    #[default]
    Auto,
    Enabled,
    Disabled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmNetConfig {
    #[serde(default)]
    pub mode: VmNetMode,
    #[serde(default)]
    pub ipv4: u32,
    #[serde(default)]
    pub netmask: u32,
    #[serde(default)]
    pub gateway: u32,
    #[serde(default)]
    pub mac: [u8; 6],
    #[serde(default = "default_vm_net_mtu")]
    pub mtu: u16,
    #[serde(default)]
    pub jumbo_frame: VmNetJumboFrame,
}

const fn default_vm_net_mtu() -> u16 {
    NET_DEFAULT_MTU
}

impl Default for VmNetConfig {
    fn default() -> Self {
        Self {
            mode: VmNetMode::Disabled,
            ipv4: 0,
            netmask: 0,
            gateway: 0,
            mac: [0; 6],
            mtu: NET_DEFAULT_MTU,
            jumbo_frame: VmNetJumboFrame::Auto,
        }
    }
}

impl VmNetConfig {
    pub fn disabled() -> Self {
        Self::default()
    }

    pub fn packet(ipv4: u32, netmask: u32, gateway: u32, mac: [u8; 6]) -> Self {
        Self {
            mode: VmNetMode::Packet,
            ipv4,
            netmask,
            gateway,
            mac,
            mtu: NET_DEFAULT_MTU,
            jumbo_frame: VmNetJumboFrame::Auto,
        }
    }

    pub fn effective_mtu(&self) -> u16 {
        if self.mode != VmNetMode::Packet {
            return NET_DEFAULT_MTU;
        }
        match self.jumbo_frame {
            VmNetJumboFrame::Disabled if self.mtu > NET_DEFAULT_MTU => NET_DEFAULT_MTU,
            _ => self.mtu,
        }
    }

    pub fn packet_buf_size(&self) -> u32 {
        packet_buf_size_for_mtu(self.effective_mtu())
    }

    pub fn validate(&self) -> Result<()> {
        if self.mode == VmNetMode::Packet {
            let effective_mtu = self.effective_mtu();
            if !(576..=NET_PACKET_MAX_MTU).contains(&effective_mtu) {
                return Err(Error::InvalidConfig(format!(
                    "packet effective MTU {} from requested MTU {} is outside the supported IPv4 range 576..={}",
                    effective_mtu, self.mtu, NET_PACKET_MAX_MTU
                )));
            }
            if self.ipv4 == 0 {
                return Err(Error::InvalidConfig(
                    "packet networking requires a non-zero IPv4 address".to_string(),
                ));
            }
            if self.netmask == 0 {
                return Err(Error::InvalidConfig(
                    "packet networking requires a non-zero IPv4 netmask".to_string(),
                ));
            }
            if self.mac == [0; 6] {
                return Err(Error::InvalidConfig(
                    "packet networking requires a non-zero MAC address".to_string(),
                ));
            }
            if (self.mac[0] & 1) != 0 {
                return Err(Error::InvalidConfig(
                    "packet networking requires a unicast MAC address".to_string(),
                ));
            }
        }

        Ok(())
    }
}

fn resolve_host_tsc_source_with<F>(source: HostTscSource, calibrate: F) -> Result<HostTscKHz>
where
    F: FnOnce() -> std::result::Result<HostTscKHz, HostTscCalibrationError>,
{
    match source {
        HostTscSource::Auto => Ok(calibrate()?),
        HostTscSource::Fixed(khz) => Ok(khz),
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

const SERIAL_PORT: u16 = 0x3f8;

/// Reason why the VM stopped running.
#[derive(Debug, Clone, PartialEq)]
pub enum ShutdownReason {
    /// The program ended normally, with status 0.
    Halted,
    /// The program ended with this status, which is not 0.
    Failed(u8),
    /// The guest panicked. The serial output has the message.
    Panicked,
    /// Guest triggered a shutdown (e.g., triple fault).
    Shutdown,
    /// A vCPU encountered an error during execution.
    Error(String),
}

/// Output collected from running a VM with all vCPUs in parallel.
pub struct VmOutput {
    /// Serial output collected from all vCPUs, interleaved in arrival order.
    pub serial_output: String,
    /// Why the VM stopped.
    pub shutdown_reason: ShutdownReason,
}

pub struct Vm {
    _kvm_ctx: KvmContext,
    _vm_fd: VmFd,
    pub vcpus: Vec<VCpu>,
    /// Before `memory`, which it uses, so that it is dropped first.
    attached_dir: Arc<AttachedDirState>,
    memory: MemoryRegion,
    config: VmConfig,
    pub control: ControlPlane,
    net: Arc<Mutex<NetBackend>>,
    tsc_offsets: Vec<i64>,
    startup_create_trace: StartupCreateTrace,
    last_elf_load_trace: StartupElfLoadTrace,
    stack_pool_clean_after_elf: bool,
}

impl Drop for Vm {
    /// The host may still read files for the VM. That keeps its memory, but begins nothing new.
    fn drop(&mut self) {
        let _ = self.end_file_calls();
    }
}

/// Marks a `Vm::run()` vCPU thread as gone and wakes the thread waiting for it.
/// A panicking vCPU thread also requests shutdown, so the others are stopped
/// and the panic reaches the caller.
struct VcpuThreadExit<'a> {
    shutdown: &'a AtomicBool,
    slot: &'a AtomicU64,
    running: &'a AtomicUsize,
    waiter: &'a std::thread::Thread,
}

impl Drop for VcpuThreadExit<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.shutdown.store(true, Ordering::Release);
        }
        self.slot.store(0, Ordering::Release);
        self.running.fetch_sub(1, Ordering::AcqRel);
        self.waiter.unpark();
    }
}

impl Vm {
    fn packet_net_prefault_enabled() -> bool {
        std::env::var("HF_PACKET_NET_PREFAULT").map_or(true, |value| {
            !matches!(
                value.as_str(),
                "0" | "false" | "False" | "FALSE" | "off" | "OFF" | "no" | "NO"
            )
        })
    }

    fn prefault_packet_net_region(memory: &mut MemoryRegion, config: &VmConfig) -> Result<()> {
        if config.net.mode != VmNetMode::Packet || !Self::packet_net_prefault_enabled() {
            return Ok(());
        }

        let layout = config.net_region_layout();
        debug!(
            base = %format!("{:#x}", layout.base),
            size = %format!("{:#x}", layout.size),
            lanes = layout.packet_lane_count,
            packet_buf_size = layout.packet_buf_size,
            "Pre-populating Packet net-region backing pages"
        );
        memory.prefault_range(layout.base, layout.size)
    }

    fn encode_boot_config(config: &VmConfig) -> Result<(Vec<u8>, u32)> {
        let argc = config.args.len() as u32;
        let effective_env = effective_boot_env(config);
        let envc = effective_env.len() as u32;
        let argv_offset = BootConfigHeader::BYTE_LEN;
        let env_offset = argv_offset + config.args.len() * BootConfigArgEntry::BYTE_LEN;
        let string_pool_offset = env_offset + effective_env.len() * BootConfigEnvEntry::BYTE_LEN;
        let mut payload = vec![0u8; BOOT_CONFIG_SIZE];
        let mut cursor = string_pool_offset;
        let mut arg_entries = Vec::with_capacity(config.args.len());
        let mut env_entries = Vec::with_capacity(config.env.len());

        for arg in &config.args {
            let bytes = arg.as_bytes();
            let end = cursor + bytes.len();
            if end > BOOT_CONFIG_SIZE {
                return Err(Error::InvalidConfig(format!(
                    "boot config exceeds {} bytes while encoding argv",
                    BOOT_CONFIG_SIZE
                )));
            }
            payload[cursor..end].copy_from_slice(bytes);
            arg_entries.push(BootConfigArgEntry {
                offset: cursor as u32,
                len: bytes.len() as u32,
            });
            cursor = end;
        }

        for (key, value) in &effective_env {
            let key_bytes = key.as_bytes();
            let key_end = cursor + key_bytes.len();
            if key_end > BOOT_CONFIG_SIZE {
                return Err(Error::InvalidConfig(format!(
                    "boot config exceeds {} bytes while encoding env key",
                    BOOT_CONFIG_SIZE
                )));
            }
            payload[cursor..key_end].copy_from_slice(key_bytes);
            let key_offset = cursor as u32;
            cursor = key_end;

            let value_bytes = value.as_bytes();
            let value_end = cursor + value_bytes.len();
            if value_end > BOOT_CONFIG_SIZE {
                return Err(Error::InvalidConfig(format!(
                    "boot config exceeds {} bytes while encoding env value",
                    BOOT_CONFIG_SIZE
                )));
            }
            payload[cursor..value_end].copy_from_slice(value_bytes);
            env_entries.push(BootConfigEnvEntry {
                key_offset,
                key_len: key_bytes.len() as u32,
                value_offset: cursor as u32,
                value_len: value_bytes.len() as u32,
            });
            cursor = value_end;
        }

        let blob_offset = cursor;
        let blob_end = blob_offset + config.config_blob.len();
        if blob_end > BOOT_CONFIG_SIZE {
            return Err(Error::InvalidConfig(format!(
                "boot config exceeds {} bytes while encoding config blob",
                BOOT_CONFIG_SIZE
            )));
        }
        payload[blob_offset..blob_end].copy_from_slice(&config.config_blob);

        let header = BootConfigHeader {
            magic: BOOT_CONFIG_MAGIC,
            version: BOOT_CONFIG_VERSION,
            flags: 0,
            argc,
            envc,
            argv_offset: argv_offset as u32,
            env_offset: env_offset as u32,
            string_pool_offset: string_pool_offset as u32,
            blob_offset: blob_offset as u32,
            blob_len: config.config_blob.len() as u32,
            reserved: [0; 28],
        };
        payload[0..BootConfigHeader::BYTE_LEN].copy_from_slice(&header.to_bytes());

        let mut argv_cursor = argv_offset;
        for entry in arg_entries {
            payload[argv_cursor..argv_cursor + BootConfigArgEntry::BYTE_LEN]
                .copy_from_slice(&entry.to_bytes());
            argv_cursor += BootConfigArgEntry::BYTE_LEN;
        }

        let mut env_cursor = env_offset;
        for entry in env_entries {
            payload[env_cursor..env_cursor + BootConfigEnvEntry::BYTE_LEN]
                .copy_from_slice(&entry.to_bytes());
            env_cursor += BootConfigEnvEntry::BYTE_LEN;
        }

        Ok((payload, blob_end.max(BootConfigHeader::BYTE_LEN) as u32))
    }

    fn write_boot_metadata(
        memory: &mut MemoryRegion,
        config: &VmConfig,
        stack_pd_boundary_addr: u64,
        stack_start: u64,
        stack_pool_clean: bool,
    ) -> Result<()> {
        let (boot_config, boot_config_len) = Self::encode_boot_config(config)?;
        memory.write_at(BOOT_CONFIG_BASE, &boot_config)?;

        debug_assert!(config.num_vcpus <= u16::MAX as usize);
        let net_layout = config.net_region_layout();
        let mut flags = BOOT_INFO_FLAG_HAS_BOOT_CONFIG
            | BOOT_INFO_FLAG_HAS_NET_LAYOUT
            | BOOT_INFO_FLAG_NET_REGION_HOST_INIT;
        if stack_pool_clean {
            flags |= BOOT_INFO_FLAG_STACK_POOL_CLEAN;
        }
        let boot_info = BootInfo::new_with_net_layout(
            config.memory_size,
            config.num_vcpus as u16,
            stack_pd_boundary_addr,
            stack_start,
            BOOT_CONFIG_BASE,
            boot_config_len,
            flags,
            net_layout.base,
            net_layout.size,
        );
        memory.write_at(BOOT_INFO_ADDR, &boot_info.to_bytes())
    }

    fn install_boot_gdt(memory: &mut MemoryRegion) -> Result<()> {
        let mut gdt = [0u8; GDT_SIZE];
        for (index, descriptor) in [GDT_NULL, GDT_CODE64, GDT_DATA64].into_iter().enumerate() {
            let start = index * core::mem::size_of::<u64>();
            gdt[start..start + 8].copy_from_slice(&descriptor.to_le_bytes());
        }
        memory.write_at(GDT_ADDR, &gdt)
    }

    pub fn new(config: VmConfig) -> Result<Self> {
        Self::new_with_tsc_resolver(config, calibrated_host_tsc_khz)
    }

    fn new_with_tsc_resolver<F>(config: VmConfig, calibrate_host_tsc: F) -> Result<Self>
    where
        F: FnOnce() -> std::result::Result<HostTscKHz, HostTscCalibrationError>,
    {
        let mut startup_create_trace = StartupCreateTrace {
            started_tsc: host_tsc_now(),
            ..StartupCreateTrace::default()
        };

        if config.memory_size > MAX_SUPPORTED_MEMORY {
            return Err(Error::InvalidConfig(format!(
                "memory_size {:#x} exceeds MAX_SUPPORTED_MEMORY {:#x} (1 GB)",
                config.memory_size, MAX_SUPPORTED_MEMORY
            )));
        }

        // Reject malformed attachment sets before allocating anything.
        config.validate_attached_dirs()?;
        config.validate_net()?;
        config.validate_spinning_vcpus()?;
        let host_tsc_khz = resolve_host_tsc_source_with(config.host_tsc, calibrate_host_tsc)?.get();

        let layout =
            MemoryLayout::validate(config.num_vcpus, config.memory_size, VCPU_BOOT_STACK_SIZE)?;
        config.validate_dynamic_net_layout(stack_pd_boundary(config.memory_size))?;
        startup_create_trace.after_validate_tsc = host_tsc_now();

        debug!(
            num_vcpus = config.num_vcpus,
            memory_size = %format!("{:#x}", config.memory_size),
            pt_end = %format!("{:#x}", layout.pt_end),
            stack_floor = %format!("{:#x}", layout.stack_floor),
            guard_gap = %format!("{:#x}", layout.guard_gap),
            max_vcpus = MemoryLayout::max_vcpus_for_memory(
                config.memory_size,
                VCPU_BOOT_STACK_SIZE,
            ),
            "Memory layout validated"
        );

        let kvm_ctx = KvmContext::new()?;
        startup_create_trace.after_kvm_context_tsc = host_tsc_now();

        if config.num_vcpus > kvm_ctx.max_vcpus() {
            return Err(Error::InvalidConfig(format!(
                "requested {} vCPUs but KVM max is {}",
                config.num_vcpus,
                kvm_ctx.max_vcpus()
            )));
        }

        let vm_fd = kvm_ctx.create_vm()?;
        startup_create_trace.after_create_vm_tsc = host_tsc_now();

        let mut memory = MemoryRegion::new(0, config.memory_size, 0)?;
        startup_create_trace.after_memory_alloc_tsc = host_tsc_now();
        setup_identity_page_tables(&mut memory, config.memory_size)?;
        startup_create_trace.after_identity_page_tables_tsc = host_tsc_now();
        Self::install_boot_gdt(&mut memory)?;
        startup_create_trace.after_boot_gdt_tsc = host_tsc_now();

        Self::write_boot_metadata(
            &mut memory,
            &config,
            stack_pd_boundary(config.memory_size),
            STACK_TOP,
            true,
        )?;
        startup_create_trace.after_boot_metadata_tsc = host_tsc_now();

        map_memory_region(
            &vm_fd,
            memory.slot(),
            memory.guest_phys_addr,
            memory.memory_size,
            memory.host_addr as u64,
        )?;
        startup_create_trace.after_map_memory_tsc = host_tsc_now();

        // Reuse the process-wide KVM-supported CPUID template, then program it
        // into each vCPU so the guest sees host-matching features.
        let supported_cpuid = kvm_ctx.supported_cpuid()?;
        startup_create_trace.after_cpuid_tsc = host_tsc_now();

        let mut vcpus = Vec::with_capacity(config.num_vcpus);
        for i in 0..config.num_vcpus {
            let vcpu = VCpu::new(&vm_fd, i)?;
            vcpu.vcpu_fd().set_cpuid2(supported_cpuid)?;
            vcpus.push(vcpu);
        }
        startup_create_trace.after_vcpu_setup_tsc = host_tsc_now();

        let mut tsc_offsets = Vec::with_capacity(config.num_vcpus);
        for (i, vcpu) in vcpus.iter().enumerate() {
            // The metrics blocks are initialized from this value and every
            // guest timestamp the VM reports is translated through it, so an
            // unavailable offset fails VM creation. Defaulting to 0 would
            // silently claim the guest and host clocks coincide.
            let tsc_offset = crate::metrics::capture_tsc_offset(vcpu.vcpu_fd())?;
            tsc_offsets.push(tsc_offset);
            crate::metrics::init_metrics_block(&mut memory, i as u32, tsc_offset, host_tsc_khz)?;
        }
        startup_create_trace.after_metrics_blocks_tsc = host_tsc_now();

        let control = ControlPlane::new(config.num_vcpus, memory.host_addr);
        startup_create_trace.after_control_plane_tsc = host_tsc_now();
        let net = Arc::new(Mutex::new(NetBackend::new_with_config_and_vcpus(
            memory.host_addr,
            config.memory_size,
            config.net.clone(),
            config.num_vcpus,
        )));
        Self::prefault_packet_net_region(&mut memory, &config)?;
        startup_create_trace.after_net_backend_tsc = host_tsc_now();
        let attached_dir = AttachedDirState::new_with_heap_end(
            &config.attached_dirs,
            memory.shared(),
            config.memory_size,
            config.net_region_layout().base,
        )
        .map_err(|e| Error::InvalidConfig(format!("failed to open attached directory: {e}")))?;
        startup_create_trace.after_attached_dir_tsc = host_tsc_now();

        Ok(Self {
            _kvm_ctx: kvm_ctx,
            _vm_fd: vm_fd,
            vcpus,
            memory,
            config,
            control,
            net,
            attached_dir,
            tsc_offsets,
            startup_create_trace,
            last_elf_load_trace: StartupElfLoadTrace::default(),
            stack_pool_clean_after_elf: true,
        })
    }

    pub fn load_code(&mut self, code: &[u8]) -> Result<()> {
        let offset = GUEST_CODE_START;
        // A later non-empty ELF boot starts the stack pool at least one huge
        // page after GUEST_CODE_START. Larger raw-code writes may dirty bytes
        // that would otherwise be advertised as a clean final stack pool.
        if code.len() as u64 > HUGE_PAGE_SIZE {
            self.stack_pool_clean_after_elf = false;
        }
        self.memory.write_at(offset, code)
    }

    pub fn finalize_layout(&mut self, load_size: u64) -> Result<()> {
        let binary_end = binary_end_aligned(load_size);
        let binary_pd_count = ((binary_end - GUEST_CODE_START) / HUGE_PAGE_SIZE) as usize;
        let stack_pd_count = stack_pd_count(self.config.memory_size);
        let stack_pd_boundary = binary_end + stack_pd_count as u64 * HUGE_PAGE_SIZE;
        let net_layout = self.config.net_region_layout();
        if stack_pd_boundary >= net_layout.base {
            return Err(Error::InvalidConfig(format!(
                "binary too large for memory_size {:#x}: stack boundary {:#x} leaves \
                 {} byte(s) of heap before the net region — guest PAGE_ALLOCATOR would \
                 init with zero usable pages",
                self.config.memory_size,
                stack_pd_boundary,
                net_layout.base.saturating_sub(stack_pd_boundary)
            )));
        }
        finalize_binary_layout(&mut self.memory, binary_pd_count, stack_pd_count)?;
        Self::write_boot_metadata(
            &mut self.memory,
            &self.config,
            stack_pd_boundary,
            binary_end,
            self.stack_pool_clean_after_elf,
        )
    }

    pub fn set_boot_config(
        &mut self,
        args: Vec<String>,
        env: Vec<(String, String)>,
        config_blob: Vec<u8>,
    ) -> Result<()> {
        self.config.args = args;
        self.config.env = env;
        self.config.config_blob = config_blob;
        Self::write_boot_metadata(
            &mut self.memory,
            &self.config,
            stack_pd_boundary(self.config.memory_size),
            STACK_TOP,
            false,
        )
    }

    pub fn load_elf(&mut self, elf_bytes: &[u8]) -> Result<LoadedElf> {
        let mut trace = StartupElfLoadTrace {
            started_tsc: host_tsc_now(),
            ..StartupElfLoadTrace::default()
        };
        let loaded = ElfLoader::load(
            elf_bytes,
            self.memory.as_mut_slice(),
            GUEST_CODE_START as usize,
        )?;
        trace.after_elf_copy_tsc = host_tsc_now();
        self.finalize_layout(loaded.load_size as u64)?;
        trace.after_finalize_layout_tsc = host_tsc_now();
        self.control.reinit_blocks();
        trace.after_control_reinit_tsc = host_tsc_now();
        self.last_elf_load_trace = trace;
        Ok(loaded)
    }

    /// Mark the guest memory as no longer eligible for clean-stack-pool boot
    /// assertions until a full reset establishes the invariant again.
    pub fn mark_guest_memory_dirty(&mut self) {
        self.stack_pool_clean_after_elf = false;
    }

    pub fn startup_create_trace(&self) -> StartupCreateTrace {
        self.startup_create_trace
    }

    pub fn last_elf_load_trace(&self) -> StartupElfLoadTrace {
        self.last_elf_load_trace
    }

    pub fn setup_vcpus(&self, entry_point: u64) -> Result<()> {
        let layout = MemoryLayout::validate(
            self.config.num_vcpus,
            self.config.memory_size,
            VCPU_BOOT_STACK_SIZE,
        )?;

        for (i, vcpu) in self.vcpus.iter().enumerate() {
            let stack_offset = (i as u64) * VCPU_BOOT_STACK_SIZE;
            let vcpu_stack_top = STACK_TOP - stack_offset;
            let vcpu_stack_bottom = vcpu_stack_top - VCPU_BOOT_STACK_SIZE;

            if vcpu_stack_bottom < layout.pt_end {
                return Err(Error::InvalidConfig(format!(
                    "vCPU {} stack bottom {:#x} overlaps page tables ending at {:#x}",
                    i, vcpu_stack_bottom, layout.pt_end
                )));
            }

            vcpu.setup_long_mode(PML4_ADDR, entry_point, vcpu_stack_top)?;
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub(crate) fn run_vcpu(&mut self, vcpu_id: usize) -> Result<VmExit> {
        if vcpu_id >= self.vcpus.len() {
            return Err(Error::InvalidConfig(format!(
                "vCPU {} does not exist (max: {})",
                vcpu_id,
                self.vcpus.len() - 1
            )));
        }

        self.mark_guest_memory_dirty();
        match self.vcpus[vcpu_id].run()? {
            VcpuRunResult::Halt => Ok(VmExit::Halt { vcpu_id }),
            VcpuRunResult::IrqWindowOpen => Ok(VmExit::Error {
                vcpu_id,
                message: "unexpected IrqWindowOpen exit".to_string(),
            }),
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
                } else if port == ATTACHED_DIR_PORT {
                    // `attached_dir` hypercall doorbell — service synchronously
                    // from the vCPU thread. See `attached_dir::handle_doorbell`.
                    self.attached_dir.handle_doorbell(&data, &mut OnFixedCore);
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

    pub fn run(&mut self) -> Result<VmOutput> {
        self.mark_guest_memory_dirty();
        let mut vcpus = std::mem::take(&mut self.vcpus);
        let control = std::mem::replace(&mut self.control, ControlPlane::empty());
        let attached_dir = self.attached_dir.clone();
        let shutdown = AtomicBool::new(false);
        let shutdown_reason: Mutex<Option<ShutdownReason>> = Mutex::new(None);
        let (tx, rx) = mpsc::channel::<u8>();
        // A vCPU that polls for work in the guest never exits to the host on its
        // own, so after one vCPU sees shutdown the others are signalled out of
        // `KVM_RUN`. Each slot holds a running vCPU thread's pthread id, or 0.
        crate::kflux::install_sigusr1_handler()?;
        let vcpu_threads: Vec<AtomicU64> = vcpus.iter().map(|_| AtomicU64::new(0)).collect();
        let running_vcpus = AtomicUsize::new(vcpus.len());
        let waiter = std::thread::current();
        let tsc_offsets = &self.tsc_offsets;

        std::thread::scope(|s| {
            for (vcpu, thread_slot) in vcpus.iter_mut().zip(&vcpu_threads) {
                let tx = tx.clone();
                let control = &control;
                let running_vcpus = &running_vcpus;
                let waiter = &waiter;
                let attached_dir = attached_dir.clone();
                let shutdown = &shutdown;
                let shutdown_reason = &shutdown_reason;
                s.spawn(move || {
                    thread_slot.store(unsafe { libc::pthread_self() } as u64, Ordering::Release);
                    // Runs on every exit from this thread, a panic included.
                    let _exit = VcpuThreadExit {
                        shutdown,
                        slot: thread_slot,
                        running: running_vcpus,
                        waiter,
                    };
                    let vcpu_id = vcpu.id();
                    // Without Fluxion, nobody else wakes a yielded vCPU when the time of
                    // a thread that sleeps there is up, or when the host raises an event.
                    let wait_for_wake = |observed_seq| {
                        let has_to_wake = || {
                            let guest_now =
                                (host_tsc_now() as i64).wrapping_sub(tsc_offsets[vcpu_id]) as u64;
                            control.vcpu_state(vcpu_id) == VcpuState::Yielded
                                && (control.read_sleep_deadline(vcpu_id) <= guest_now
                                    || control.host_events().waiting_since().is_some())
                        };
                        control.wait_for_wake_completion(vcpu_id, observed_seq, || {
                            shutdown.load(Ordering::Acquire) || has_to_wake()
                        });
                        if has_to_wake() {
                            let _ = control.publish_wake_on_core(vcpu_id, vcpu_id);
                        }
                    };
                    let mut non_explicit_halt_count = 0usize;
                    loop {
                        if shutdown.load(Ordering::Acquire) {
                            break;
                        }
                        match vcpu.run() {
                            Ok(VcpuRunResult::Halt) => {
                                if control.check_status(vcpu_id) == ControlStatus::Yield {
                                    let observed_seq = control.wake_completion_seq(vcpu_id);
                                    match control.handle_guest_status(vcpu_id, ControlStatus::Yield)
                                    {
                                        Ok(GuestStatusAction::WaitForWake) => {
                                            non_explicit_halt_count = 0;
                                            wait_for_wake(observed_seq);
                                        }
                                        Ok(GuestStatusAction::Continue) => {}
                                        Err(error) => {
                                            debug!(
                                                vcpu_id,
                                                ?error,
                                                "shared-memory yield status ignored on HLT"
                                            );
                                        }
                                    }
                                }
                                // `Vm::run()` is the unmanaged integration-test
                                // runner: there is no Fluxion dataplane policy
                                // loop to notice a voluntarily yielded vCPU that
                                // later receives movable work. Let the host
                                // publish an explicit wake for exactly that
                                // case before the current vCPU blocks or
                                // re-enters a HLT loop.
                                if control.wake_runnable_yielded_vcpu().is_some() {
                                    non_explicit_halt_count = 0;
                                }
                                // If this vCPU is behind the explicit wake boundary,
                                // block the host thread until a completed wake is
                                // published rather than spinning back into KVM_RUN.
                                if let Some(observed_seq) = control
                                    .needs_explicit_wake(vcpu_id)
                                    .then(|| control.wake_completion_seq(vcpu_id))
                                {
                                    non_explicit_halt_count = 0;
                                    wait_for_wake(observed_seq);
                                } else {
                                    non_explicit_halt_count =
                                        non_explicit_halt_count.saturating_add(1);
                                    if non_explicit_halt_count >= UNMANAGED_IDLE_HALT_WAKE_THRESHOLD
                                    {
                                        if control.wake_any_yielded_vcpu().is_some() {
                                            non_explicit_halt_count = 0;
                                        } else {
                                            non_explicit_halt_count =
                                                UNMANAGED_IDLE_HALT_RECHECK_THRESHOLD;
                                        }
                                    }
                                }
                                if shutdown.load(Ordering::Acquire) {
                                    break;
                                }
                            }
                            Ok(VcpuRunResult::IoOut { port, data }) => {
                                non_explicit_halt_count = 0;
                                if port == SERIAL_PORT {
                                    for &b in &data {
                                        let _ = tx.send(b);
                                    }
                                } else if port == CONTROL_PORT && data.len() >= 2 {
                                    let value = u16::from_le_bytes([data[0], data[1]]);
                                    let guest_vcpu_id = (value >> 8) as usize;
                                    let status = (value & 0xFF) as u8;
                                    debug!(
                                        "Received from CTRL_PORT: guest_vcpu_id={}, status={}",
                                        guest_vcpu_id, status
                                    );
                                    control.handle_io_status(guest_vcpu_id, status);
                                } else if port == SHUTDOWN_PORT {
                                    let mut reason = shutdown_reason.lock().unwrap();
                                    if reason.is_none() {
                                        *reason =
                                            Some(if data.first() == Some(&SHUTDOWN_CODE_PANIC) {
                                                ShutdownReason::Panicked
                                            } else {
                                                match data.get(1) {
                                                    None | Some(0) => ShutdownReason::Halted,
                                                    Some(&status) => ShutdownReason::Failed(status),
                                                }
                                            });
                                    }
                                    shutdown.store(true, Ordering::Release);
                                    waiter.unpark();
                                    break;
                                } else if port == ATTACHED_DIR_PORT {
                                    // `attached_dir` hypercall doorbell. Runs
                                    // inline in this vCPU thread; the host-side
                                    // handle-table mutex is the only cross-vCPU
                                    // serialization point.
                                    attached_dir.handle_doorbell(&data, &mut OnFixedCore);
                                }
                            }
                            Ok(VcpuRunResult::MmioWrite { addr, data }) => {
                                non_explicit_halt_count = 0;
                                if addr >= CONTROL_PLANE_BASE {
                                    control.handle_mmio_write(addr, &data);
                                }
                            }
                            Ok(VcpuRunResult::MmioRead { addr }) => {
                                non_explicit_halt_count = 0;
                                if addr >= CONTROL_PLANE_BASE {
                                    let _ = control.handle_mmio_read(addr);
                                }
                            }
                            Ok(VcpuRunResult::Shutdown) => {
                                let mut reason = shutdown_reason.lock().unwrap();
                                if reason.is_none() {
                                    *reason = Some(ShutdownReason::Shutdown);
                                }
                                shutdown.store(true, Ordering::Release);
                                waiter.unpark();
                                break;
                            }
                            Ok(
                                VcpuRunResult::IrqWindowOpen
                                | VcpuRunResult::Interrupted
                                | VcpuRunResult::Retry
                                | VcpuRunResult::IoIn { .. }
                                | VcpuRunResult::Unknown(_),
                            ) => {}
                            Err(e) => {
                                debug!("vCPU {} error: {}", vcpu_id, e);
                                let mut reason = shutdown_reason.lock().unwrap();
                                if reason.is_none() {
                                    *reason = Some(ShutdownReason::Error(e.to_string()));
                                }
                                shutdown.store(true, Ordering::Release);
                                waiter.unpark();
                                break;
                            }
                        }
                    }
                });
            }
            drop(tx);

            while !shutdown.load(Ordering::Acquire) && running_vcpus.load(Ordering::Acquire) > 0 {
                std::thread::park();
            }
            // Repeat the signal: one that lands between two `KVM_RUN` calls does
            // not interrupt the next. Scoped threads are joined only after this
            // closure returns, so every stored id still names a live thread.
            while running_vcpus.load(Ordering::Acquire) > 0 {
                for slot in &vcpu_threads {
                    let thread = slot.load(Ordering::Acquire);
                    if thread != 0 {
                        unsafe { libc::pthread_kill(thread as libc::pthread_t, libc::SIGUSR1) };
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });

        let mut serial_output = String::new();
        for byte in rx.try_iter() {
            serial_output.push(byte as char);
        }

        let shutdown_reason = shutdown_reason
            .into_inner()
            .unwrap()
            .unwrap_or(ShutdownReason::Halted);

        self.vcpus = vcpus;
        self.control = control;
        Ok(VmOutput {
            serial_output,
            shutdown_reason,
        })
    }

    /// Reset the VM for reuse with a new configuration.
    ///
    /// The memory reset strategy follows the active allocation mode:
    /// `MADV_DONTNEED` for lazy mmap-backed memory, or zero-fill for eager
    /// allocation.
    pub fn reset(&mut self, new_config: VmConfig) -> Result<()> {
        let host_tsc_khz = new_config.resolved_host_tsc_khz()?.get();
        new_config.validate_net()?;
        new_config.validate_spinning_vcpus()?;
        new_config.validate_dynamic_net_layout(stack_pd_boundary(new_config.memory_size))?;

        self.check_file_calls_have_ended()?;

        // Reset all guest-visible bytes from the prior VM run.
        self.memory.reset_region(0, self.memory.memory_size)?;

        // Rebuild deterministic structures for new config
        setup_identity_page_tables(&mut self.memory, new_config.memory_size)?;
        Self::write_boot_metadata(
            &mut self.memory,
            &new_config,
            stack_pd_boundary(new_config.memory_size),
            STACK_TOP,
            true,
        )?;
        Self::install_boot_gdt(&mut self.memory)?;

        // Rebuild control plane and net backend for new vCPU count
        self.control = ControlPlane::new(new_config.num_vcpus, self.memory.host_addr);
        self.net = Arc::new(Mutex::new(NetBackend::new_with_config_and_vcpus(
            self.memory.host_addr,
            new_config.memory_size,
            new_config.net.clone(),
            new_config.num_vcpus,
        )));
        Self::prefault_packet_net_region(&mut self.memory, &new_config)?;
        new_config.validate_attached_dirs()?;
        self.attached_dir = AttachedDirState::new_with_heap_end(
            &new_config.attached_dirs,
            self.memory.shared(),
            new_config.memory_size,
            new_config.net_region_layout().base,
        )
        .map_err(|e| Error::InvalidConfig(format!("failed to open attached directory: {e}")))?;

        // Re-init metrics blocks zeroed by MADV_DONTNEED (tsc_offsets persist from creation)
        for i in 0..new_config.num_vcpus.min(self.tsc_offsets.len()) {
            crate::metrics::init_metrics_block(
                &mut self.memory,
                i as u32,
                self.tsc_offsets[i],
                host_tsc_khz,
            )?;
        }

        self.config = new_config;
        self.stack_pool_clean_after_elf = true;
        Ok(())
    }

    /// Reset the VM for reuse from a pre-cleaned warm pool shell.
    ///
    /// Unlike `reset()`, this does NOT call MADV_DONTNEED over all memory
    /// because the shell must already have been cleaned during pool release or
    /// an equivalent full reset. This preserves warm EPT entries for fast boot
    /// regardless of allocation strategy. The provisional `STACK_TOP` metadata
    /// written here does not advertise a clean stack pool; `load_elf()` rewrites
    /// BootInfo with the final binary-end stack start and may then advertise
    /// the clean stack-pool assertion.
    pub fn reset_warm(&mut self, new_config: VmConfig) -> Result<()> {
        let host_tsc_khz = new_config.resolved_host_tsc_khz()?.get();
        new_config.validate_net()?;
        new_config.validate_spinning_vcpus()?;
        new_config.validate_dynamic_net_layout(stack_pd_boundary(new_config.memory_size))?;
        if !self.stack_pool_clean_after_elf {
            return Err(Error::InvalidConfig(
                "reset_warm requires a pre-cleaned shell; call reset() before returning dirty VMs to the warm pool"
                    .to_string(),
            ));
        }
        self.check_file_calls_have_ended()?;
        let net_layout = new_config.net_region_layout();
        self.memory.reset_region(net_layout.base, net_layout.size)?;

        setup_identity_page_tables(&mut self.memory, new_config.memory_size)?;
        Self::write_boot_metadata(
            &mut self.memory,
            &new_config,
            stack_pd_boundary(new_config.memory_size),
            STACK_TOP,
            false,
        )?;
        Self::install_boot_gdt(&mut self.memory)?;

        self.control = ControlPlane::new(new_config.num_vcpus, self.memory.host_addr);
        self.net = Arc::new(Mutex::new(NetBackend::new_with_config_and_vcpus(
            self.memory.host_addr,
            new_config.memory_size,
            new_config.net.clone(),
            new_config.num_vcpus,
        )));
        Self::prefault_packet_net_region(&mut self.memory, &new_config)?;
        new_config.validate_attached_dirs()?;
        self.attached_dir = AttachedDirState::new_with_heap_end(
            &new_config.attached_dirs,
            self.memory.shared(),
            new_config.memory_size,
            new_config.net_region_layout().base,
        )
        .map_err(|e| Error::InvalidConfig(format!("failed to open attached directory: {e}")))?;

        for i in 0..new_config.num_vcpus.min(self.tsc_offsets.len()) {
            crate::metrics::init_metrics_block(
                &mut self.memory,
                i as u32,
                self.tsc_offsets[i],
                host_tsc_khz,
            )?;
        }

        self.config = new_config;
        self.stack_pool_clean_after_elf = true;
        Ok(())
    }

    /// Lets the VM make no more calls for files. Returns whether all earlier ones have ended.
    /// Before that, a reset fails: the host could write into the memory of the next run.
    pub fn end_file_calls(&self) -> bool {
        self.attached_dir.close()
    }

    fn check_file_calls_have_ended(&self) -> Result<()> {
        if self.end_file_calls() {
            return Ok(());
        }
        Err(Error::MemoryAllocation(
            "the host still reads a file into the memory of the VM".into(),
        ))
    }

    /// Expose the KVM VM file descriptor for external vCPU creation.
    pub fn vm_fd(&self) -> &VmFd {
        &self._vm_fd
    }

    /// Expose memory host address for external access.
    pub fn memory_host_addr(&self) -> *mut u8 {
        self.memory.host_addr
    }

    /// Per-vCPU runtime telemetry; never authorizes ownership or replaces ParkAck.
    pub fn runtime_transfer(
        &self,
        vcpu: usize,
    ) -> &hyperflux_common::runtime_transfer::RuntimeTransfer {
        assert!(vcpu < hyperflux_common::layout::MAX_SUPPORTED_VCPUS);
        // SAFETY: aligned reserved telemetry page in every supported VM layout.
        unsafe {
            &*self
                .memory
                .host_addr
                .add(hyperflux_common::runtime_transfer::address(vcpu) as usize)
                .cast()
        }
    }

    /// Read the opt-in single-vCPU application probe.
    pub fn transfer_probe(&self) -> &hyperflux_common::transfer_probe::TransferProbe {
        // SAFETY: all supported VM memory layouts contain this aligned reserved
        // page. Its atomic fields accept the initial zero image; the reference
        // cannot outlive this VM's mapping.
        unsafe {
            &*self
                .memory
                .host_addr
                .add(hyperflux_common::transfer_probe::TRANSFER_PROBE_ADDR as usize)
                .cast()
        }
    }

    pub fn net_backend(&self) -> Arc<Mutex<NetBackend>> {
        self.net.clone()
    }

    /// Access the per-VM `attached_dir` subsystem state (for tests + telemetry).
    pub fn attached_dir(&self) -> &Arc<AttachedDirState> {
        &self.attached_dir
    }

    /// Replace the `attached_dir` subsystem state with a fresh set of
    /// specs, rebuilding only the attachment table + handle state.
    ///
    /// Intended to be called **after** `Vm::new()` but **before** any
    /// vCPU thread is started, so in-flight guest hypercalls observe
    /// the new table atomically from the host side. The VM's memory,
    /// net backend, control plane, and vCPU fds are all preserved.
    ///
    /// The Fluxion daemon uses this to add the `attached_dirs` of an
    /// `ApiCommand::Boot` to an already-created VM.
    pub fn set_attached_dirs(&mut self, specs: Vec<AttachedDirSpec>) -> Result<()> {
        self.config.attached_dirs = specs;
        self.config.validate_attached_dirs()?;
        self.attached_dir = AttachedDirState::new_with_heap_end(
            &self.config.attached_dirs,
            self.memory.shared(),
            self.config.memory_size,
            self.config.net_region_layout().base,
        )
        .map_err(|e| Error::InvalidConfig(format!("failed to open attached directory: {e}")))?;
        Ok(())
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

    pub fn tsc_offsets(&self) -> &[i64] {
        &self.tsc_offsets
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

    pub fn needs_explicit_wake(&self, vcpu_id: usize) -> bool {
        self.control.needs_explicit_wake(vcpu_id)
    }

    pub fn is_reclaim_safe_for_transfer(&self, vcpu_id: usize) -> bool {
        self.control.is_reclaim_safe_for_transfer(vcpu_id)
    }

    pub fn is_voluntary_idle(&self, vcpu_id: usize) -> bool {
        self.control.is_voluntary_idle(vcpu_id)
    }

    pub fn activate(&mut self, vcpu_id: usize) {
        self.control.activate(vcpu_id);
    }

    pub fn vcpu_state(&self, vcpu_id: usize) -> VcpuState {
        self.control.state(vcpu_id)
    }

    /// Activate a vCPU and track its assignment to a specific physical core.
    pub fn activate_on_core(&mut self, vcpu_id: usize, core_id: usize) {
        self.control.activate_on_core(vcpu_id, core_id);
    }

    /// Wake a dormant, parked, or yielded vCPU on a specific physical core.
    pub fn wake_on_core(
        &mut self,
        vcpu_id: usize,
        core_id: usize,
    ) -> std::result::Result<VcpuState, crate::control::TransitionError> {
        self.control.wake_on_core(vcpu_id, core_id)
    }

    /// Wake a dormant, parked, or yielded vCPU and publish completion in one step.
    pub fn publish_wake_on_core(
        &mut self,
        vcpu_id: usize,
        core_id: usize,
    ) -> std::result::Result<VcpuState, crate::control::TransitionError> {
        self.control.publish_wake_on_core(vcpu_id, core_id)
    }

    /// Deactivate a vCPU (transition from Parked/Yielded to Dormant).
    /// Returns true if successful, false if vCPU was not in a deactivatable state.
    pub fn deactivate(&mut self, vcpu_id: usize) -> bool {
        self.control.deactivate(vcpu_id)
    }

    /// Get the physical core assigned to a vCPU, if active or parking.
    pub fn core_assignment(&self, vcpu_id: usize) -> Option<usize> {
        self.control.core_assignment(vcpu_id)
    }

    /// Wait for a vCPU to acknowledge park request with bounded timeout.
    /// Returns true if acknowledged, false if timed out.
    pub fn bounded_wait_park_ack(&mut self, vcpu_id: usize, timeout: Duration) -> bool {
        self.control.bounded_wait_park_ack(vcpu_id, timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::{
        BOOT_CONFIG_BASE, BOOT_INFO_ADDR, BOOT_INFO_FLAG_HAS_BOOT_CONFIG,
        BOOT_INFO_FLAG_HAS_NET_LAYOUT, BOOT_INFO_FLAG_NET_REGION_HOST_INIT,
        BOOT_INFO_FLAG_STACK_POOL_CLEAN, BootConfigArgEntry, BootConfigEnvEntry, BootConfigHeader,
        NetRegionHeader, layout::binary_end_aligned,
    };

    fn guest_code_hlt_loop() -> Vec<u8> {
        vec![0xf4, 0xeb, 0xfd]
    }

    fn guest_code_shutdown_port() -> Vec<u8> {
        // mov edx, 0x520; xor al, al; out dx, al; hlt; jmp $-3
        vec![
            0xBA, 0x20, 0x05, 0x00, 0x00, 0x30, 0xC0, 0xEE, 0xF4, 0xEB, 0xFD,
        ]
    }

    fn boot_config_env(
        mem: &[u8],
        base: usize,
        header: &BootConfigHeader,
        idx: usize,
    ) -> (String, String) {
        let entry_offset = base + header.env_offset as usize + idx * BootConfigEnvEntry::BYTE_LEN;
        let entry = BootConfigEnvEntry::from_bytes(
            mem[entry_offset..entry_offset + BootConfigEnvEntry::BYTE_LEN]
                .try_into()
                .unwrap(),
        );
        let key_bytes = &mem[base + entry.key_offset as usize
            ..base + entry.key_offset as usize + entry.key_len as usize];
        let value_bytes = &mem[base + entry.value_offset as usize
            ..base + entry.value_offset as usize + entry.value_len as usize];
        (
            core::str::from_utf8(key_bytes).unwrap().to_string(),
            core::str::from_utf8(value_bytes).unwrap().to_string(),
        )
    }

    fn read_boot_info(vm: &Vm) -> BootInfo {
        BootInfo::from_bytes(
            vm.memory().as_slice()[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        )
    }

    #[test]
    fn test_vm_config_default_defers_tsc_calibration() {
        let config = VmConfig::default();
        assert_eq!(config.host_tsc, HostTscSource::Auto);
    }

    #[test]
    fn test_vm_config_auto_propagates_tsc_calibration_failure() {
        let err = resolve_host_tsc_source_with(HostTscSource::Auto, || {
            Err(HostTscCalibrationError::ClockGettime { errno: 22 })
        })
        .unwrap_err();

        assert!(matches!(
            err,
            Error::HostTscCalibration(HostTscCalibrationError::ClockGettime { errno: 22 })
        ));
    }

    #[test]
    fn test_vm_new_auto_propagates_tsc_calibration_failure() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        let err = match Vm::new_with_tsc_resolver(config, || {
            Err(HostTscCalibrationError::ClockGettime { errno: 22 })
        }) {
            Ok(_) => panic!("Vm::new_with_tsc_resolver should fail on calibration error"),
            Err(err) => err,
        };

        assert!(matches!(
            err,
            Error::HostTscCalibration(HostTscCalibrationError::ClockGettime { errno: 22 })
        ));
    }

    #[test]
    fn test_vm_config_fixed_skips_tsc_calibration() {
        let khz = HostTscKHz::new(3_200_000).unwrap();
        let resolved = resolve_host_tsc_source_with(HostTscSource::Fixed(khz), || {
            Err(HostTscCalibrationError::ClockGettime { errno: 22 })
        })
        .unwrap();

        assert_eq!(resolved, khz);
    }

    #[test]
    fn test_create_vm_single_vcpu() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
            ..VmConfig::default()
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
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(result.is_ok(), "Failed to create VM: {:?}", result.err());
        let vm = result.unwrap();
        assert_eq!(vm.num_vcpus(), 2);
    }

    #[test]
    fn test_create_vm_zero_vcpus_rejected() {
        let config = VmConfig {
            num_vcpus: 0,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(result.is_err());
        let msg = result.err().unwrap().to_string();
        assert!(msg.contains("num_vcpus must be at least 1"), "got: {msg}");
    }

    #[test]
    fn test_create_vm_too_many_vcpus_rejected() {
        let config = VmConfig {
            num_vcpus: hyperflux_common::MAX_SUPPORTED_VCPUS + 1,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(result.is_err());
        let msg = result.err().unwrap().to_string();
        assert!(
            msg.contains("maximum"),
            "error should mention maximum vCPU limit: {msg}"
        );
    }

    #[test]
    fn test_create_vm_rejects_spinning_vcpus_above_num_vcpus() {
        let config = VmConfig {
            num_vcpus: 2,
            spinning_vcpus: 3,
            ..VmConfig::default()
        };
        let err = match Vm::new(config) {
            Ok(_) => panic!("spinning_vcpus must be bounded by num_vcpus"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("spinning_vcpus"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_create_vm_256mb() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x10000000, // 256 MB
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(
            result.is_ok(),
            "Failed to create 256MB VM: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_create_vm_1gb() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x4000_0000, // 1 GB
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(
            result.is_ok(),
            "Failed to create 1GB VM: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_create_vm_exceeds_max_supported() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x8000_0000, // 2 GB — over MAX_SUPPORTED_MEMORY
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(result.is_err());
        let msg = result.err().unwrap().to_string();
        assert!(
            msg.contains("MAX_SUPPORTED_MEMORY"),
            "error should mention MAX_SUPPORTED_MEMORY: {msg}"
        );
    }

    #[test]
    fn test_boot_info_contains_memory_size() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x10000000, // 256 MB
            ..VmConfig::default()
        };
        let vm = Vm::new(config).unwrap();
        let mem = vm.memory().as_slice();
        let offset = BOOT_INFO_ADDR as usize;
        let memory_size = u64::from_le_bytes(mem[offset..offset + 8].try_into().unwrap());
        assert_eq!(memory_size, 0x10000000);
    }

    #[test]
    fn test_boot_info_advertises_stack_pool_clean_for_fresh_vm() {
        let vm = Vm::new(VmConfig::default()).unwrap();
        let boot_info = read_boot_info(&vm);
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            BOOT_INFO_FLAG_STACK_POOL_CLEAN
        );
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT,
            BOOT_INFO_FLAG_NET_REGION_HOST_INIT
        );
    }

    #[test]
    fn a_vm_that_is_gone_makes_no_more_calls_for_files() {
        let vm = Vm::new(VmConfig::default()).unwrap();
        let files = vm.attached_dir().clone();
        assert!(!files.is_closed());
        drop(vm);
        assert!(files.is_closed());
    }

    #[test]
    fn test_boot_info_contains_dynamic_net_layout() {
        let config = VmConfig {
            num_vcpus: 6,
            net: VmNetConfig::packet(
                u32::from_be_bytes([10, 77, 0, 10]),
                u32::from_be_bytes([255, 255, 255, 0]),
                0,
                [0x02, 0, 0, 0, 0x77, 0x0a],
            ),
            ..VmConfig::default()
        };
        let expected = config.net_region_layout();
        let vm = Vm::new(config).unwrap();
        let mem = vm.memory().as_slice();
        let boot_info = BootInfo::from_bytes(
            mem[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        );
        assert!(boot_info.flags & BOOT_INFO_FLAG_HAS_NET_LAYOUT != 0);
        assert!(boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN != 0);
        assert!(boot_info.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT != 0);
        assert_eq!(boot_info.net_region_base, expected.base);
        assert_eq!(boot_info.net_region_size, expected.size);

        let header = unsafe {
            core::ptr::read_volatile(
                vm.memory_host_addr().add(expected.base as usize) as *const NetRegionHeader
            )
        };
        assert_eq!(header.packet_lane_count, 6);
        assert_eq!(header.packet_slot_count, expected.packet_slot_count);
    }

    #[test]
    fn test_jumbo_disabled_clamps_effective_packet_layout() {
        let mut net = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 11]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x0b],
        );
        net.mtu = 9000;
        net.jumbo_frame = VmNetJumboFrame::Disabled;

        let config = VmConfig {
            num_vcpus: 2,
            net,
            ..VmConfig::default()
        };
        assert_eq!(config.net.mtu, 9000);
        assert_eq!(config.net.effective_mtu(), NET_DEFAULT_MTU);
        assert_eq!(
            config.net.packet_buf_size(),
            packet_buf_size_for_mtu(NET_DEFAULT_MTU)
        );

        let expected = config.net_region_layout();
        let vm = Vm::new(config).unwrap();
        let header = unsafe {
            core::ptr::read_volatile(
                vm.memory_host_addr().add(expected.base as usize) as *const NetRegionHeader
            )
        };
        let status = vm
            .net_backend()
            .lock()
            .unwrap()
            .device_status_snapshot()
            .expect("device status");

        assert_eq!(
            header.packet_buf_size as usize,
            hyperflux_common::net::NET_PACKET_BUF_SIZE
        );
        assert_eq!(status.mtu, NET_DEFAULT_MTU);
    }

    #[test]
    fn test_jumbo_policy_is_reflected_in_guest_boot_env() {
        let mut net = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 13]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x0d],
        );
        net.mtu = 9000;
        net.jumbo_frame = VmNetJumboFrame::Disabled;
        let mut config = VmConfig {
            net,
            ..VmConfig::default()
        };

        let env = effective_boot_env(&config);
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_MTU")
                .map(|(_, value)| value.as_str()),
            Some("1500")
        );
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_JUMBO")
                .map(|(_, value)| value.as_str()),
            Some("0")
        );

        config.net.jumbo_frame = VmNetJumboFrame::Enabled;
        let env = effective_boot_env(&config);
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_MTU")
                .map(|(_, value)| value.as_str()),
            Some("9000")
        );
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_JUMBO")
                .map(|(_, value)| value.as_str()),
            Some("1")
        );
    }

    #[test]
    fn test_jumbo_enabled_preserves_normal_mtu_request() {
        let mut net = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 14]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x0e],
        );
        net.mtu = NET_DEFAULT_MTU;
        net.jumbo_frame = VmNetJumboFrame::Enabled;

        let config = VmConfig {
            net,
            ..VmConfig::default()
        };

        assert_eq!(config.net.effective_mtu(), NET_DEFAULT_MTU);
        assert_eq!(
            config.net.packet_buf_size(),
            packet_buf_size_for_mtu(NET_DEFAULT_MTU)
        );
        let env = effective_boot_env(&config);
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_MTU")
                .map(|(_, value)| value.as_str()),
            Some("1500")
        );
        assert_eq!(
            env.iter()
                .find(|(key, _)| key == "HYPERFLUX_NET_JUMBO")
                .map(|(_, value)| value.as_str()),
            Some("0")
        );
    }

    #[test]
    fn test_jumbo_disabled_clamps_before_mtu_validation() {
        let mut net = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 12]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x0c],
        );
        net.mtu = NET_PACKET_MAX_MTU + 1;
        net.jumbo_frame = VmNetJumboFrame::Disabled;

        net.validate()
            .expect("disabled jumbo should clamp the effective MTU before validation");
        assert_eq!(net.effective_mtu(), NET_DEFAULT_MTU);

        net.jumbo_frame = VmNetJumboFrame::Auto;
        let err = net
            .validate()
            .expect_err("auto jumbo should reject an unsupported effective MTU");
        assert!(
            err.to_string().contains("effective MTU"),
            "unexpected error: {err}"
        );

        net.jumbo_frame = VmNetJumboFrame::Enabled;
        assert!(
            net.validate().is_err(),
            "explicit jumbo enable should reject an unsupported effective MTU"
        );
    }

    #[test]
    fn test_reset_warm_recomputes_packet_net_layout() {
        let packet4 = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 4]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x04],
        );
        let packet8 = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 8]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x08],
        );
        let mut vm = Vm::new(VmConfig {
            num_vcpus: 4,
            net: packet4,
            ..VmConfig::default()
        })
        .unwrap();

        let new_config = VmConfig {
            num_vcpus: 8,
            net: packet8,
            ..VmConfig::default()
        };
        let expected = new_config.net_region_layout();
        vm.reset_warm(new_config).unwrap();

        let backend_layout = vm.net_backend().lock().unwrap().net_region_layout();
        assert_eq!(backend_layout, expected);
        let boot_info = BootInfo::from_bytes(
            vm.memory().as_slice()[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        );
        assert_eq!(boot_info.net_region_base, expected.base);
        assert_eq!(boot_info.net_region_size, expected.size);
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            0,
            "reset_warm writes provisional STACK_TOP metadata; load_elf/finalize_layout advertises the clean final stack pool"
        );
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT,
            BOOT_INFO_FLAG_NET_REGION_HOST_INIT
        );
        assert_eq!(vm.net_backend().lock().unwrap().packet_lane_count(), 8);
    }

    #[test]
    fn test_reset_warm_requires_precleaned_stack_pool_contract() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.mark_guest_memory_dirty();
        let err = vm
            .reset_warm(VmConfig::default())
            .expect_err("reset_warm must reject dirty shells");
        assert!(
            err.to_string().contains("pre-cleaned shell"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_encode_boot_config_default_payload_includes_disabled_net_mode_env() {
        let (payload, used_len) =
            Vm::encode_boot_config(&VmConfig::default()).expect("encode default boot config");
        let header = BootConfigHeader::from_bytes(
            payload[0..BootConfigHeader::BYTE_LEN].try_into().unwrap(),
        );

        assert!(used_len as usize > BootConfigHeader::BYTE_LEN);
        assert_eq!(header.magic, hyperflux_common::BOOT_CONFIG_MAGIC);
        assert_eq!(header.version, hyperflux_common::BOOT_CONFIG_VERSION);
        assert_eq!(header.argc, 0);
        assert_eq!(header.envc, 1);
        assert_eq!(header.blob_len, 0);
        assert_eq!(
            boot_config_env(&payload, 0, &header, 0),
            ("HYPERFLUX_NET_MODE".to_string(), "disabled".to_string())
        );
    }

    #[test]
    fn test_encode_boot_config_includes_nonzero_spinning_vcpus_env() {
        let config = VmConfig {
            num_vcpus: 4,
            spinning_vcpus: 2,
            ..VmConfig::default()
        };
        let (payload, _used_len) =
            Vm::encode_boot_config(&config).expect("encode spinning vCPU config");
        let header = BootConfigHeader::from_bytes(
            payload[0..BootConfigHeader::BYTE_LEN].try_into().unwrap(),
        );

        assert_eq!(header.envc, 2);
        assert_eq!(
            boot_config_env(&payload, 0, &header, 1),
            ("HYPERFLUX_SPINNING_VCPUS".to_string(), "2".to_string())
        );
    }

    #[test]
    fn test_encode_boot_config_rejects_over_budget_payload() {
        let config = VmConfig {
            config_blob: vec![0u8; hyperflux_common::BOOT_CONFIG_SIZE + 1],
            ..VmConfig::default()
        };
        let error = Vm::encode_boot_config(&config).expect_err("oversized boot config should fail");
        assert!(
            error
                .to_string()
                .contains(&hyperflux_common::BOOT_CONFIG_SIZE.to_string()),
            "error should mention the boot config budget"
        );
    }

    #[test]
    fn test_boot_info_contains_config_locator_and_boot_config_payload() {
        let config = VmConfig {
            args: vec![
                "guest-app".to_string(),
                "--mode".to_string(),
                "serve".to_string(),
            ],
            env: vec![("MODE".to_string(), "serve".to_string())],
            config_blob: b"guest-config-v1".to_vec(),
            ..VmConfig::default()
        };
        let vm = Vm::new(config.clone()).expect("vm with boot config should build");
        let mem = vm.memory.as_slice();

        let boot_info = hyperflux_common::layout::BootInfo::from_bytes(
            mem[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        );
        assert_eq!(boot_info.config_base, BOOT_CONFIG_BASE);
        assert!(boot_info.flags & BOOT_INFO_FLAG_HAS_BOOT_CONFIG != 0);
        assert!(boot_info.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT != 0);
        assert!(boot_info.config_len as usize >= BootConfigHeader::BYTE_LEN);

        let header = BootConfigHeader::from_bytes(
            mem[BOOT_CONFIG_BASE as usize..BOOT_CONFIG_BASE as usize + BootConfigHeader::BYTE_LEN]
                .try_into()
                .unwrap(),
        );
        assert_eq!(header.argc, 3);
        assert_eq!(header.envc, 2);
        assert_eq!(header.blob_len, config.config_blob.len() as u32);

        let first_arg = BootConfigArgEntry::from_bytes(
            mem[BOOT_CONFIG_BASE as usize + header.argv_offset as usize
                ..BOOT_CONFIG_BASE as usize
                    + header.argv_offset as usize
                    + BootConfigArgEntry::BYTE_LEN]
                .try_into()
                .unwrap(),
        );
        let first_arg_bytes = &mem[BOOT_CONFIG_BASE as usize + first_arg.offset as usize
            ..BOOT_CONFIG_BASE as usize + first_arg.offset as usize + first_arg.len as usize];
        assert_eq!(core::str::from_utf8(first_arg_bytes).unwrap(), "guest-app");

        assert_eq!(
            boot_config_env(mem, BOOT_CONFIG_BASE as usize, &header, 0),
            ("HYPERFLUX_NET_MODE".to_string(), "disabled".to_string())
        );
        assert_eq!(
            boot_config_env(mem, BOOT_CONFIG_BASE as usize, &header, 1),
            ("MODE".to_string(), "serve".to_string())
        );
    }

    #[test]
    fn test_set_boot_config_rewrites_boot_payload() {
        let mut vm = Vm::new(VmConfig {
            num_vcpus: 4,
            spinning_vcpus: 2,
            ..VmConfig::default()
        })
        .expect("vm should build");
        vm.set_boot_config(
            vec!["bench".to_string()],
            vec![("MODE".to_string(), "packet".to_string())],
            b"packet-bench".to_vec(),
        )
        .expect("set boot config");

        let mem = vm.memory.as_slice();
        let header = BootConfigHeader::from_bytes(
            mem[BOOT_CONFIG_BASE as usize..BOOT_CONFIG_BASE as usize + BootConfigHeader::BYTE_LEN]
                .try_into()
                .unwrap(),
        );
        assert_eq!(header.argc, 1);
        assert_eq!(header.envc, 3);
        assert_eq!(header.blob_len, b"packet-bench".len() as u32);

        let first_arg = BootConfigArgEntry::from_bytes(
            mem[BOOT_CONFIG_BASE as usize + header.argv_offset as usize
                ..BOOT_CONFIG_BASE as usize
                    + header.argv_offset as usize
                    + BootConfigArgEntry::BYTE_LEN]
                .try_into()
                .unwrap(),
        );
        let first_arg_bytes = &mem[BOOT_CONFIG_BASE as usize + first_arg.offset as usize
            ..BOOT_CONFIG_BASE as usize + first_arg.offset as usize + first_arg.len as usize];
        assert_eq!(core::str::from_utf8(first_arg_bytes).unwrap(), "bench");
        assert_eq!(
            boot_config_env(mem, BOOT_CONFIG_BASE as usize, &header, 1),
            ("HYPERFLUX_SPINNING_VCPUS".to_string(), "2".to_string())
        );
        assert_eq!(
            boot_config_env(mem, BOOT_CONFIG_BASE as usize, &header, 2),
            ("MODE".to_string(), "packet".to_string())
        );
    }

    #[test]
    fn test_boot_info_default_memory_size() {
        let config = VmConfig::default();
        let vm = Vm::new(config).unwrap();
        let mem = vm.memory().as_slice();
        let offset = BOOT_INFO_ADDR as usize;
        let memory_size = u64::from_le_bytes(mem[offset..offset + 8].try_into().unwrap());
        assert_eq!(memory_size, DEFAULT_VM_MEMORY_SIZE);
    }

    #[test]
    fn test_finalize_layout_writes_boot_info() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        let load_size = 0x1234;
        vm.memory.write_at(GUEST_CODE_START, &[0xaa; 16]).unwrap();
        vm.finalize_layout(load_size).unwrap();

        let boot_info = read_boot_info(&vm);
        assert_eq!(boot_info.stack_start, binary_end_aligned(load_size));
        assert_eq!(
            boot_info.stack_pd_boundary,
            boot_info.stack_start + stack_pd_count(vm.config.memory_size) as u64 * HUGE_PAGE_SIZE
        );
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            BOOT_INFO_FLAG_STACK_POOL_CLEAN
        );
    }

    #[test]
    fn test_dirty_guest_memory_clears_future_stack_pool_clean_assertion() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.mark_guest_memory_dirty();
        vm.finalize_layout(0x1234).unwrap();

        let boot_info = read_boot_info(&vm);
        assert_eq!(boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN, 0);
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_NET_REGION_HOST_INIT,
            BOOT_INFO_FLAG_NET_REGION_HOST_INIT
        );
    }

    #[test]
    fn test_reset_restores_stack_pool_clean_assertion() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.mark_guest_memory_dirty();
        vm.reset(VmConfig::default()).unwrap();

        let boot_info = read_boot_info(&vm);
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            BOOT_INFO_FLAG_STACK_POOL_CLEAN
        );
    }

    #[test]
    fn test_reset_warm_advertises_stack_pool_clean_after_final_layout() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.reset_warm(VmConfig::default()).unwrap();
        assert_eq!(
            read_boot_info(&vm).flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            0
        );

        vm.finalize_layout(0x1234).unwrap();
        let boot_info = read_boot_info(&vm);
        assert_eq!(
            boot_info.flags & BOOT_INFO_FLAG_STACK_POOL_CLEAN,
            BOOT_INFO_FLAG_STACK_POOL_CLEAN
        );
        assert_eq!(boot_info.stack_start, binary_end_aligned(0x1234));
    }

    #[test]
    fn test_binary_too_large_for_memory() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        let load_size =
            vm.config.memory_size - GUEST_CODE_START - vm.config.net_region_layout().size
                + HUGE_PAGE_SIZE;
        let err = vm.finalize_layout(load_size).unwrap_err().to_string();
        assert!(err.contains("binary too large"), "got: {err}");
    }

    #[test]
    fn test_finalize_layout_rejects_zero_heap() {
        let config = VmConfig {
            memory_size: 0x800000, // 8 MB — exactly where stack_pd_boundary meets net_region_base
            ..VmConfig::default()
        };
        let mut vm = Vm::new(config).unwrap();
        let err = vm.finalize_layout(HUGE_PAGE_SIZE).unwrap_err().to_string();
        assert!(err.contains("zero usable pages"), "got: {err}");
    }

    #[test]
    fn test_create_vm_memory_too_small_rejected() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x80000, // 512KB, below STACK_TOP
            ..VmConfig::default()
        };
        let result = Vm::new(config);
        assert!(result.is_err());
        let msg = result.err().unwrap().to_string();
        assert!(
            msg.contains("STACK_TOP") || msg.contains("0x200000"),
            "error should mention STACK_TOP: {msg}"
        );
    }

    #[test]
    fn test_create_vm_max_vcpus_for_8mb() {
        let max = MemoryLayout::max_vcpus_for_memory(0x800000, VCPU_BOOT_STACK_SIZE);
        assert_eq!(max, hyperflux_common::MAX_SUPPORTED_VCPUS);
        let config = VmConfig {
            num_vcpus: max,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        assert!(
            Vm::new(config).is_ok(),
            "should succeed with max vCPUs ({max})"
        );

        let config = VmConfig {
            num_vcpus: max + 1,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        assert!(
            Vm::new(config).is_err(),
            "should fail with max+1 vCPUs ({})",
            max + 1
        );
    }

    #[test]
    fn test_run_halt_guest() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
            ..VmConfig::default()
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
            ..VmConfig::default()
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
    fn test_run_parallel_halt() {
        let config = VmConfig {
            num_vcpus: 2,
            memory_size: 0x800000,
            ..VmConfig::default()
        };
        let mut vm = Vm::new(config).expect("Failed to create VM");
        vm.load_code(&guest_code_shutdown_port())
            .expect("Failed to load code");
        vm.setup_vcpus(GUEST_CODE_START)
            .expect("Failed to setup vCPUs");
        let output = vm.run().expect("Failed to run VM");
        assert_eq!(output.shutdown_reason, ShutdownReason::Halted);
    }

    #[test]
    fn test_guest_io_output() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
            ..VmConfig::default()
        };

        let mut vm = Vm::new(config).expect("Failed to create VM");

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

    #[test]
    fn test_reset_rebuilds_packet_net_backend_state() {
        let packet4 = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 4]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x04],
        );
        let packet2 = VmNetConfig::packet(
            u32::from_be_bytes([10, 77, 0, 2]),
            u32::from_be_bytes([255, 255, 255, 0]),
            0,
            [0x02, 0, 0, 0, 0x77, 0x02],
        );
        let mut vm = Vm::new(VmConfig {
            num_vcpus: 4,
            memory_size: 0x2000000,
            net: packet4,
            ..VmConfig::default()
        })
        .expect("Failed to create VM");
        let original_backend = vm.net_backend();
        assert_eq!(original_backend.lock().unwrap().packet_lane_count(), 4);

        let new_config = VmConfig {
            num_vcpus: 2,
            memory_size: 0x2000000,
            net: packet2,
            ..VmConfig::default()
        };
        let expected_layout = new_config.net_region_layout();
        vm.reset(new_config).expect("reset should succeed");

        let rebuilt_backend = vm.net_backend();
        assert!(
            !Arc::ptr_eq(&original_backend, &rebuilt_backend),
            "reset must replace the net backend instead of preserving stale host state"
        );
        let backend = rebuilt_backend.lock().unwrap();
        assert_eq!(backend.net_region_layout(), expected_layout);
        assert_eq!(backend.packet_lane_count(), 2);
    }

    #[test]
    fn test_boot_info_stack_start_matches_binary_end_aligned() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.memory.write_at(GUEST_CODE_START, &[0xcc; 16]).unwrap();
        vm.finalize_layout(1024).unwrap();

        let boot_info = BootInfo::from_bytes(
            &vm.memory().as_slice()[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        );
        assert_eq!(
            boot_info.stack_start,
            binary_end_aligned(1024),
            "stack_start must equal binary_end_aligned(1024) = 0x400000"
        );
    }

    #[test]
    fn test_binary_zero_size_uses_guest_code_start() {
        let mut vm = Vm::new(VmConfig::default()).unwrap();
        vm.finalize_layout(0).unwrap();

        let boot_info = BootInfo::from_bytes(
            &vm.memory().as_slice()[BOOT_INFO_ADDR as usize..BOOT_INFO_ADDR as usize + 64]
                .try_into()
                .unwrap(),
        );
        assert_eq!(
            boot_info.stack_start, STACK_TOP,
            "binary_end_aligned(0) should equal STACK_TOP (no binary)"
        );
    }
}
