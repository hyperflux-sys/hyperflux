pub mod attached_dir;
pub mod control;
pub mod core_usage;
pub mod file_io;
pub mod host_call;
pub mod host_tsc;
pub mod kflux;
pub mod kvm;
pub mod loader;
pub mod memory;
pub mod metrics;
pub mod net_backend;
pub mod orchestrator;
pub mod regs;
pub mod vcpu;
pub mod vm;
pub mod waiting_threads;

pub use attached_dir::{
    AttachedDirConfigError, AttachedDirSpec, AttachedDirState, validate_attached_dirs,
};
pub use control::{ControlPlane, DEFAULT_PARK_ACK_TIMEOUT, VcpuState};
pub use host_call::{HostCall, OnFixedCore};
pub use host_tsc::{HostTscCalibrationError, HostTscKHz, HostTscSource, calibrated_host_tsc_khz};
pub use hyperflux_common::telemetry::HarvestMechanism;
pub use kflux::{KfluxHandle, KfluxShmCore};
pub use orchestrator::{Orchestrator, OrchestratorConfig};
pub use vcpu::{ForcedPreemption, VCpu};
pub use vm::{ShutdownReason, Vm, VmConfig, VmExit, VmNetConfig, VmNetMode, VmOutput};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("KVM error: {0}")]
    Kvm(#[from] kvm_ioctls::Error),

    #[error("Failed to create VM: {0}")]
    CreateVm(String),

    #[error("Failed to create vCPU: {0}")]
    CreateVcpu(String),

    #[error("Failed to map memory: {0}")]
    MapMemory(String),

    #[error("Failed to set registers: {0}")]
    SetRegisters(String),

    #[error("Failed to run vCPU: {0}")]
    RunVcpu(String),

    #[error("Memory allocation failed: {0}")]
    MemoryAllocation(String),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Host TSC calibration failed: {0}")]
    HostTscCalibration(#[from] crate::host_tsc::HostTscCalibrationError),

    #[error("Memory layout validation failed: {0}")]
    MemoryLayout(#[from] hyperflux_common::MemoryLayoutError),

    #[error("ELF load error: {0}")]
    LoadElf(#[from] crate::loader::LoadError),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
