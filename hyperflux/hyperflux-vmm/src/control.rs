use hyperflux_common::{
    ControlCommand, ControlStatus, VcpuControlBlock, CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VcpuState {
    Dormant,
    Active,
    Parking,
    Parked,
    Yielded,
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
        self.vcpu_states[vcpu_id] = VcpuState::Parking;
        let block = self.get_block_mut(vcpu_id);
        block.command = ControlCommand::ParkRequest as u8;
    }

    pub fn activate(&mut self, vcpu_id: usize) {
        self.vcpu_states[vcpu_id] = VcpuState::Active;
        let block = self.get_block_mut(vcpu_id);
        block.command = ControlCommand::Activate as u8;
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

        let status = ControlStatus::from(status_byte);
        match status {
            ControlStatus::ParkAck => {
                self.vcpu_states[vcpu_id] = VcpuState::Parked;
            }
            ControlStatus::Yield => {
                self.vcpu_states[vcpu_id] = VcpuState::Yielded;
            }
            ControlStatus::Running => {
                self.vcpu_states[vcpu_id] = VcpuState::Active;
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
            match status {
                ControlStatus::ParkAck => {
                    self.vcpu_states[vcpu_id] = VcpuState::Parked;
                }
                ControlStatus::Yield => {
                    self.vcpu_states[vcpu_id] = VcpuState::Yielded;
                }
                ControlStatus::Running => {
                    self.vcpu_states[vcpu_id] = VcpuState::Active;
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
    use std::alloc::{alloc_zeroed, dealloc, Layout};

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
        assert_eq!(cp.state(0), VcpuState::Active);

        cp.request_park(0);
        assert_eq!(cp.state(0), VcpuState::Parking);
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
