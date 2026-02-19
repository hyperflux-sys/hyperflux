//! Control plane structures for FluxOS-VMM communication.
//!
//! Memory layout: CONTROL_PLANE_BASE contains per-vCPU control blocks,
//! each 64 bytes, used for MMIO-based bidirectional communication.
//!
//! I/O port signaling: Guest writes to CONTROL_PORT to notify VMM of status changes.
//! Format: (vcpu_id << 8) | status

/// Base address for control plane memory region (above page tables, below guest code)
pub const CONTROL_PLANE_BASE: u64 = 0x30000;

/// Size of each per-vCPU control block in bytes (cache-line aligned)
pub const CONTROL_BLOCK_SIZE: usize = 64;

/// Stack size per vCPU (16KB)
pub const VCPU_STACK_SIZE: u64 = 0x4000;

/// I/O port for control plane signaling (guest -> host)
pub const CONTROL_PORT: u16 = 0x510;

/// Commands from host (VMM) to guest (FluxOS)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlCommand {
    /// No command pending
    None = 0,
    /// Request vCPU to park (safe stop)
    ParkRequest = 1,
    /// Activate a dormant/parked vCPU
    Activate = 2,
}

impl From<u8> for ControlCommand {
    fn from(value: u8) -> Self {
        match value {
            1 => ControlCommand::ParkRequest,
            2 => ControlCommand::Activate,
            _ => ControlCommand::None,
        }
    }
}

/// Status from guest (FluxOS) to host (VMM)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlStatus {
    /// vCPU is idle/initial state
    Idle = 0,
    /// vCPU is actively running uThreads
    Running = 1,
    /// vCPU acknowledges park request (safe to deschedule)
    ParkAck = 2,
    /// vCPU voluntarily yields (no work, idle)
    Yield = 3,
    /// vCPU is parked (waiting for activation)
    Parked = 4,
}

impl From<u8> for ControlStatus {
    fn from(value: u8) -> Self {
        match value {
            1 => ControlStatus::Running,
            2 => ControlStatus::ParkAck,
            3 => ControlStatus::Yield,
            4 => ControlStatus::Parked,
            _ => ControlStatus::Idle,
        }
    }
}

/// Per-vCPU control block for MMIO communication.
///
/// Layout (64 bytes total, cache-line aligned):
/// - Offset 0: command (u8) - Host writes, Guest reads
/// - Offset 1: status (u8) - Guest writes, Host reads
/// - Offset 2: vcpu_id (u8)
/// - Offset 3: _pad0 (u8) - alignment padding
/// - Offset 4: runqueue_depth (u32) - Guest writes: number of runnable uThreads
/// - Offset 8: queue_delay_ns (u64) - Guest writes: latest queueing delay
/// - Offset 16: yield_count (u64) - Guest writes: cumulative voluntary yields
/// - Offset 24: steal_count (u64) - Guest writes: cumulative work steals
/// - Offset 32: reserved (32 bytes)
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct VcpuControlBlock {
    /// Command from host to guest
    pub command: u8,
    /// Status from guest to host
    pub status: u8,
    /// vCPU identifier
    pub vcpu_id: u8,
    /// Padding for alignment
    pub _pad0: u8,

    // --- Metrics fields (guest writes, host reads) ---
    /// Number of runnable uThreads in this vCPU's run queue.
    /// High values indicate demand for more cores.
    pub runqueue_depth: u32,
    /// Latest average uThread queueing delay in nanoseconds.
    /// Primary signal for core granting decisions.
    pub queue_delay_ns: u64,
    /// Cumulative count of voluntary yields (vCPU had no work).
    /// High rates indicate surplus cores.
    pub yield_count: u64,
    /// Cumulative count of work steals from other vCPUs.
    /// High rates indicate load imbalance.
    pub steal_count: u64,

    /// Reserved for future extensions
    pub reserved: [u8; 32],
}

impl VcpuControlBlock {
    /// Create a new control block with given vCPU ID
    pub const fn new(vcpu_id: u8) -> Self {
        Self {
            command: ControlCommand::None as u8,
            status: ControlStatus::Idle as u8,
            vcpu_id,
            _pad0: 0,
            runqueue_depth: 0,
            queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
            reserved: [0u8; 32],
        }
    }

    /// Get the command as enum
    pub fn command(&self) -> ControlCommand {
        ControlCommand::from(self.command)
    }

    /// Get the status as enum
    pub fn status(&self) -> ControlStatus {
        ControlStatus::from(self.status)
    }
}

impl Default for VcpuControlBlock {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Calculate the address of a vCPU's control block
#[inline]
pub const fn control_block_addr(vcpu_id: usize) -> u64 {
    CONTROL_PLANE_BASE + (vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_control_block_size() {
        assert_eq!(core::mem::size_of::<VcpuControlBlock>(), 64);
    }

    #[test]
    fn test_control_block_alignment() {
        assert_eq!(core::mem::align_of::<VcpuControlBlock>(), 64);
    }

    #[test]
    fn test_command_conversion() {
        assert_eq!(ControlCommand::from(0), ControlCommand::None);
        assert_eq!(ControlCommand::from(1), ControlCommand::ParkRequest);
        assert_eq!(ControlCommand::from(2), ControlCommand::Activate);
        assert_eq!(ControlCommand::from(255), ControlCommand::None);
    }

    #[test]
    fn test_status_conversion() {
        assert_eq!(ControlStatus::from(0), ControlStatus::Idle);
        assert_eq!(ControlStatus::from(1), ControlStatus::Running);
        assert_eq!(ControlStatus::from(2), ControlStatus::ParkAck);
        assert_eq!(ControlStatus::from(3), ControlStatus::Yield);
        assert_eq!(ControlStatus::from(4), ControlStatus::Parked);
    }

    #[test]
    fn test_control_block_addr() {
        assert_eq!(control_block_addr(0), CONTROL_PLANE_BASE);
        assert_eq!(control_block_addr(1), CONTROL_PLANE_BASE + 64);
        assert_eq!(control_block_addr(2), CONTROL_PLANE_BASE + 128);
    }
}
