use std::ptr;
use std::time::{Duration, Instant};

use hyperflux_common::{
    CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE, ControlCommand, ControlStatus, VcpuControlBlock,
};

/// Default timeout for waiting for a ParkAck from the guest.
pub const DEFAULT_PARK_ACK_TIMEOUT: Duration = Duration::from_micros(500);

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum VcpuState {
    /// vCPU is not active, no core assigned.
    Dormant,
    /// vCPU is active and pinned to the given physical core.
    Active(usize),
    /// vCPU has been asked to park but hasn't acknowledged yet.
    Parking(usize),
    /// vCPU has acknowledged park request and is safely stopped.
    Parked,
    /// vCPU has voluntarily yielded its core.
    Yielded,
}

impl Default for VcpuState {
    fn default() -> Self {
        VcpuState::Dormant
    }
}

pub struct ControlPlane {
    vcpu_states: Vec<VcpuState>,
    control_region: *mut u8,
    num_vcpus: usize,
}

impl ControlPlane {
    pub fn new(num_vcpus: usize, memory_base: *mut u8) -> Self {
        let control_region = unsafe { memory_base.add(CONTROL_PLANE_BASE as usize) };

        for i in 0..num_vcpus {
            let block = unsafe {
                &mut *(control_region.add(i * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock)
            };
            *block = VcpuControlBlock::new(i as u8);
        }

        Self {
            vcpu_states: vec![VcpuState::Dormant; num_vcpus],
            control_region,
            num_vcpus,
        }
    }

    /// Create an empty placeholder ControlPlane for the take/replace pattern.
    /// The returned instance must not be used for actual control plane operations.
    pub fn empty() -> Self {
        Self {
            vcpu_states: Vec::new(),
            control_region: std::ptr::null_mut(),
            num_vcpus: 0,
        }
    }

    fn get_block(&self, vcpu_id: usize) -> &VcpuControlBlock {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            &*(self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *const VcpuControlBlock)
        }
    }

    fn get_block_mut(&mut self, vcpu_id: usize) -> &mut VcpuControlBlock {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            &mut *(self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock)
        }
    }

    pub fn request_park(&mut self, vcpu_id: usize) {
        let core_id = match self.vcpu_states[vcpu_id] {
            VcpuState::Active(c) => c,
            _ => 0, // fallback for non-active states
        };
        self.vcpu_states[vcpu_id] = VcpuState::Parking(core_id);
        let block = self.get_block_mut(vcpu_id);
        block.command = ControlCommand::ParkRequest as u8;
    }

    /// Activate a vCPU without core tracking (legacy API).
    pub fn activate(&mut self, vcpu_id: usize) {
        self.vcpu_states[vcpu_id] = VcpuState::Active(0);
        let block = self.get_block_mut(vcpu_id);
        block.command = ControlCommand::Activate as u8;
    }

    /// Activate a vCPU and record which physical core it is assigned to.
    pub fn activate_on_core(&mut self, vcpu_id: usize, core_id: usize) {
        self.vcpu_states[vcpu_id] = VcpuState::Active(core_id);
        let block = self.get_block_mut(vcpu_id);
        block.command = ControlCommand::Activate as u8;
    }

    /// Deactivate a vCPU (transition to Dormant). Only valid from Parked or Yielded.
    pub fn deactivate(&mut self, vcpu_id: usize) -> bool {
        match self.vcpu_states[vcpu_id] {
            VcpuState::Parked | VcpuState::Yielded => {
                self.vcpu_states[vcpu_id] = VcpuState::Dormant;
                true
            }
            _ => false,
        }
    }

    /// Get the physical core assigned to a vCPU, if active.
    pub fn core_assignment(&self, vcpu_id: usize) -> Option<usize> {
        match self.vcpu_states[vcpu_id] {
            VcpuState::Active(core_id) => Some(core_id),
            VcpuState::Parking(core_id) => Some(core_id),
            _ => None,
        }
    }

    /// Read metrics from a vCPU's control block using volatile reads.
    ///
    /// Following Caladan's iokernel pattern: the guest runtime writes metrics
    /// to the shared VcpuControlBlock, and the host orchestrator reads them
    /// via volatile reads on the mmap'd memory region.
    ///
    /// Returns (runqueue_depth, queue_delay_ns, yield_count, steal_count).
    pub fn read_metrics(&self, vcpu_id: usize) -> (u32, u64, u64, u64) {
        assert!(vcpu_id < self.num_vcpus);
        let block = unsafe {
            &*(self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *const VcpuControlBlock)
        };
        unsafe {
            let depth = ptr::read_volatile(&block.runqueue_depth);
            let delay = ptr::read_volatile(&block.queue_delay_ns);
            let yields = ptr::read_volatile(&block.yield_count);
            let steals = ptr::read_volatile(&block.steal_count);
            (depth, delay, yields, steals)
        }
    }

    /// Get the number of vCPUs managed by this control plane.
    pub fn num_vcpus(&self) -> usize {
        self.num_vcpus
    }

    /// Get the current state of a vCPU.
    pub fn vcpu_state(&self, vcpu_id: usize) -> VcpuState {
        self.vcpu_states[vcpu_id]
    }

    /// Wait for a vCPU to acknowledge a park request, with bounded timeout.
    ///
    /// Returns `true` if park was acknowledged within timeout, `false` if timed out.
    /// This polls the control block status byte in a tight loop.
    pub fn bounded_wait_park_ack(&mut self, vcpu_id: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;

        loop {
            let status = self.check_status(vcpu_id);
            if status == ControlStatus::ParkAck || status == ControlStatus::Parked {
                self.vcpu_states[vcpu_id] = VcpuState::Parked;
                return true;
            }

            if Instant::now() >= deadline {
                return false;
            }

            std::thread::yield_now();
        }
    }

    pub fn check_status(&self, vcpu_id: usize) -> ControlStatus {
        let block = self.get_block(vcpu_id);
        ControlStatus::from(block.status)
    }

    pub fn check_parked(&self, vcpu_id: usize) -> bool {
        matches!(self.vcpu_states[vcpu_id], VcpuState::Parked)
    }

    pub fn check_yielded(&self, vcpu_id: usize) -> bool {
        matches!(self.vcpu_states[vcpu_id], VcpuState::Yielded)
    }

    pub fn state(&self, vcpu_id: usize) -> VcpuState {
        self.vcpu_states[vcpu_id]
    }

    pub fn handle_io_status(&mut self, vcpu_id: usize, status_byte: u8) {
        if vcpu_id >= self.num_vcpus {
            return;
        }

        let prev_core = match self.vcpu_states[vcpu_id] {
            VcpuState::Active(c) | VcpuState::Parking(c) => c,
            _ => 0,
        };

        let status = ControlStatus::from(status_byte);
        match status {
            ControlStatus::ParkAck => {
                self.vcpu_states[vcpu_id] = VcpuState::Parked;
            }
            ControlStatus::Yield => {
                self.vcpu_states[vcpu_id] = VcpuState::Yielded;
            }
            ControlStatus::Running => {
                self.vcpu_states[vcpu_id] = VcpuState::Active(prev_core);
            }
            ControlStatus::Parked => {
                self.vcpu_states[vcpu_id] = VcpuState::Parked;
            }
            ControlStatus::Idle => {}
        }
    }

    pub fn handle_mmio_write(&mut self, addr: u64, data: &[u8]) {
        if addr < CONTROL_PLANE_BASE {
            return;
        }

        let offset = (addr - CONTROL_PLANE_BASE) as usize;
        let vcpu_id = offset / CONTROL_BLOCK_SIZE;

        if vcpu_id >= self.num_vcpus {
            return;
        }

        let field_offset = offset % CONTROL_BLOCK_SIZE;

        if field_offset == 1 && !data.is_empty() {
            let status = ControlStatus::from(data[0]);
            let prev_core = match self.vcpu_states[vcpu_id] {
                VcpuState::Active(c) | VcpuState::Parking(c) => c,
                _ => 0,
            };

            match status {
                ControlStatus::ParkAck => {
                    self.vcpu_states[vcpu_id] = VcpuState::Parked;
                }
                ControlStatus::Yield => {
                    self.vcpu_states[vcpu_id] = VcpuState::Yielded;
                }
                ControlStatus::Running => {
                    self.vcpu_states[vcpu_id] = VcpuState::Active(prev_core);
                }
                ControlStatus::Parked => {
                    self.vcpu_states[vcpu_id] = VcpuState::Parked;
                }
                ControlStatus::Idle => {}
            }
        }
    }

    pub fn handle_mmio_read(&self, addr: u64) -> Vec<u8> {
        if addr < CONTROL_PLANE_BASE {
            return vec![0];
        }

        let offset = (addr - CONTROL_PLANE_BASE) as usize;
        let vcpu_id = offset / CONTROL_BLOCK_SIZE;

        if vcpu_id >= self.num_vcpus {
            return vec![0];
        }

        let field_offset = offset % CONTROL_BLOCK_SIZE;

        if field_offset == 0 {
            let block = self.get_block(vcpu_id);
            vec![block.command]
        } else {
            vec![0]
        }
    }
}

unsafe impl Send for ControlPlane {}
unsafe impl Sync for ControlPlane {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::{Layout, alloc_zeroed, dealloc};

    struct AlignedMemory {
        ptr: *mut u8,
        layout: Layout,
    }

    impl AlignedMemory {
        fn new(size: usize) -> Self {
            let layout = Layout::from_size_align(size, 64).unwrap();
            let ptr = unsafe { alloc_zeroed(layout) };
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }
    }

    impl Drop for AlignedMemory {
        fn drop(&mut self) {
            unsafe { dealloc(self.ptr, self.layout) };
        }
    }

    #[test]
    fn test_control_plane_init() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        assert_eq!(cp.state(0), VcpuState::Dormant);
        assert_eq!(cp.state(1), VcpuState::Dormant);
    }

    #[test]
    fn test_control_state_transitions() {
        let mut memory = AlignedMemory::new(0x100000);
        let mut cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        assert_eq!(cp.state(0), VcpuState::Active(0));

        cp.request_park(0);
        assert_eq!(cp.state(0), VcpuState::Parking(0));
    }

    #[test]
    fn test_handle_mmio_write_park_ack() {
        let mut memory = AlignedMemory::new(0x100000);
        let mut cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.request_park(0);

        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::ParkAck as u8]);

        assert!(cp.check_parked(0));
    }

    #[test]
    fn test_handle_mmio_write_yield() {
        let mut memory = AlignedMemory::new(0x100000);
        let mut cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::Yield as u8]);

        assert!(cp.check_yielded(0));
    }
}
