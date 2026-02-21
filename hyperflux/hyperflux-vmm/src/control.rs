use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use hyperflux_common::{
    CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE, ControlCommand, ControlStatus, VcpuControlBlock,
};

/// Default timeout for waiting for a ParkAck from the guest.
pub const DEFAULT_PARK_ACK_TIMEOUT: Duration = Duration::from_micros(500);

// --- Packed VcpuState encoding ---
//
// Each vCPU's lifecycle state is stored in an AtomicU64:
//   bits  0-7:  state discriminant
//   bits 8-63:  core_id (only meaningful for Active/Parking)
//
// This enables fully lock-free reads and writes on per-vCPU state.

const STATE_DORMANT: u64 = 0;
const STATE_ACTIVE: u64 = 1;
const STATE_PARKING: u64 = 2;
const STATE_PARKED: u64 = 3;
const STATE_YIELDED: u64 = 4;

#[inline(always)]
fn pack_state(discriminant: u64, core_id: usize) -> u64 {
    discriminant | ((core_id as u64) << 8)
}

#[inline(always)]
fn unpack_state(val: u64) -> (u64, usize) {
    (val & 0xFF, (val >> 8) as usize)
}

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

impl VcpuState {
    /// Decode from packed AtomicU64 representation.
    fn from_packed(val: u64) -> Self {
        let (disc, core_id) = unpack_state(val);
        match disc {
            STATE_DORMANT => VcpuState::Dormant,
            STATE_ACTIVE => VcpuState::Active(core_id),
            STATE_PARKING => VcpuState::Parking(core_id),
            STATE_PARKED => VcpuState::Parked,
            STATE_YIELDED => VcpuState::Yielded,
            _ => VcpuState::Dormant, // defensive fallback
        }
    }

    /// Encode to packed AtomicU64 representation.
    fn to_packed(self) -> u64 {
        match self {
            VcpuState::Dormant => pack_state(STATE_DORMANT, 0),
            VcpuState::Active(c) => pack_state(STATE_ACTIVE, c),
            VcpuState::Parking(c) => pack_state(STATE_PARKING, c),
            VcpuState::Parked => pack_state(STATE_PARKED, 0),
            VcpuState::Yielded => pack_state(STATE_YIELDED, 0),
        }
    }
}

/// Lock-free control plane for managing vCPU lifecycle states.
///
/// All methods take `&self` — no Mutex, RwLock, or `&mut self` needed.
/// Per-vCPU state is stored in `AtomicU64` (packed discriminant + core_id).
/// Shared memory reads use volatile reads on the mmap'd control region.
///
/// # Concurrency model
///
/// - **Dataplane thread**: calls `request_park`, `confirm_park`, `cancel_park`,
///   `activate_on_core`, and reads `core_assignment`/`vcpu_state`/`read_metrics`.
/// - **vCPU threads**: call `handle_io_status` and `handle_mmio_write` in response
///   to guest IO/MMIO VMExits.
///
/// Each vCPU's `AtomicU64` is independent — no cross-vCPU invariants.
/// Shared memory writes (command bytes) are safe because only the dataplane
/// thread writes commands, and each vCPU thread reads its own control block.
pub struct ControlPlane {
    /// Per-vCPU lifecycle state, packed into AtomicU64.
    vcpu_states: Vec<AtomicU64>,
    /// Raw pointer to the mmap'd control region in VM memory.
    control_region: *mut u8,
    /// Number of vCPUs managed.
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

        let vcpu_states: Vec<AtomicU64> = (0..num_vcpus)
            .map(|_| AtomicU64::new(pack_state(STATE_DORMANT, 0)))
            .collect();

        Self {
            vcpu_states,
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

    // --- Shared memory access (volatile reads/writes) ---

    fn get_block(&self, vcpu_id: usize) -> &VcpuControlBlock {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            &*(self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *const VcpuControlBlock)
        }
    }

    /// Write a command byte to a vCPU's control block in shared memory.
    ///
    /// SAFETY: Only called by the dataplane thread. Each vCPU has its own
    /// control block at a distinct offset, so no cross-vCPU aliasing.
    fn write_command(&self, vcpu_id: usize, cmd: ControlCommand) {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            let block_ptr =
                self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            ptr::write_volatile(&raw mut (*block_ptr).command, cmd as u8);
        }
    }

    // --- Per-vCPU atomic state operations ---

    /// Request a vCPU to park. Transitions Active → Parking.
    pub fn request_park(&self, vcpu_id: usize) {
        let current = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, core_id) = unpack_state(current);
        let core = if disc == STATE_ACTIVE || disc == STATE_PARKING {
            core_id
        } else {
            0
        };
        self.vcpu_states[vcpu_id].store(pack_state(STATE_PARKING, core), Ordering::Release);
        self.write_command(vcpu_id, ControlCommand::ParkRequest);
    }

    /// Cancel a pending park request, restoring the vCPU to Active state.
    ///
    /// Used when bounded_wait_park_ack times out because the guest didn't ACK.
    /// Clears the command byte so the guest stops seeing ParkRequest.
    pub fn cancel_park(&self, vcpu_id: usize) {
        let current = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, core_id) = unpack_state(current);
        match disc {
            STATE_PARKING | STATE_ACTIVE => {
                self.vcpu_states[vcpu_id]
                    .store(pack_state(STATE_ACTIVE, core_id), Ordering::Release);
                self.write_command(vcpu_id, ControlCommand::None);
            }
            _ => {} // nothing to cancel
        }
    }

    /// Poll the shared-memory status byte for a park ACK.
    ///
    /// Reads from the VcpuControlBlock via volatile read. Lock-free.
    pub fn poll_park_status(&self, vcpu_id: usize) -> bool {
        let status = self.check_status(vcpu_id);
        status == ControlStatus::ParkAck || status == ControlStatus::Parked
    }

    /// Finalize a park transition after poll_park_status returned true.
    pub fn confirm_park(&self, vcpu_id: usize) {
        self.vcpu_states[vcpu_id].store(pack_state(STATE_PARKED, 0), Ordering::Release);
    }

    /// Activate a vCPU without core tracking (legacy API).
    pub fn activate(&self, vcpu_id: usize) {
        self.vcpu_states[vcpu_id].store(pack_state(STATE_ACTIVE, 0), Ordering::Release);
        self.write_command(vcpu_id, ControlCommand::Activate);
    }

    /// Activate a vCPU and record which physical core it is assigned to.
    pub fn activate_on_core(&self, vcpu_id: usize, core_id: usize) {
        self.vcpu_states[vcpu_id].store(pack_state(STATE_ACTIVE, core_id), Ordering::Release);
        self.write_command(vcpu_id, ControlCommand::Activate);
    }

    /// Deactivate a vCPU (transition to Dormant). Only valid from Parked or Yielded.
    pub fn deactivate(&self, vcpu_id: usize) -> bool {
        let current = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, _) = unpack_state(current);
        if disc == STATE_PARKED || disc == STATE_YIELDED {
            self.vcpu_states[vcpu_id].store(pack_state(STATE_DORMANT, 0), Ordering::Release);
            true
        } else {
            false
        }
    }

    /// Get the physical core assigned to a vCPU, if active or parking.
    pub fn core_assignment(&self, vcpu_id: usize) -> Option<usize> {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, core_id) = unpack_state(val);
        if disc == STATE_ACTIVE || disc == STATE_PARKING {
            Some(core_id)
        } else {
            None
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
        VcpuState::from_packed(self.vcpu_states[vcpu_id].load(Ordering::Acquire))
    }

    /// Wait for a vCPU to acknowledge a park request, with bounded timeout.
    ///
    /// Returns `true` if park was acknowledged within timeout, `false` if timed out.
    /// This polls the control block status byte in a tight loop.
    pub fn bounded_wait_park_ack(&self, vcpu_id: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;

        loop {
            if self.poll_park_status(vcpu_id) {
                self.confirm_park(vcpu_id);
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
        ControlStatus::from(unsafe { ptr::read_volatile(&block.status) })
    }

    pub fn check_parked(&self, vcpu_id: usize) -> bool {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, _) = unpack_state(val);
        disc == STATE_PARKED
    }

    pub fn check_yielded(&self, vcpu_id: usize) -> bool {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, _) = unpack_state(val);
        disc == STATE_YIELDED
    }

    /// Alias for `vcpu_state()` — prefer `vcpu_state()` in new code.
    #[inline]
    pub fn state(&self, vcpu_id: usize) -> VcpuState {
        self.vcpu_state(vcpu_id)
    }

    /// Handle a status update from a vCPU thread (IO port path).
    ///
    /// Called by vCPU threads when the guest writes to the control port.
    /// Uses atomic load/store — no lock needed.
    pub fn handle_io_status(&self, vcpu_id: usize, status_byte: u8) {
        if vcpu_id >= self.num_vcpus {
            return;
        }

        let current = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, core_id) = unpack_state(current);
        let prev_core = if disc == STATE_ACTIVE || disc == STATE_PARKING {
            core_id
        } else {
            0
        };

        let status = ControlStatus::from(status_byte);
        let new_packed = match status {
            ControlStatus::ParkAck | ControlStatus::Parked => pack_state(STATE_PARKED, 0),
            ControlStatus::Yield => pack_state(STATE_YIELDED, 0),
            ControlStatus::Running => pack_state(STATE_ACTIVE, prev_core),
            ControlStatus::Idle => return,
        };
        self.vcpu_states[vcpu_id].store(new_packed, Ordering::Release);
    }

    /// Handle an MMIO write from a vCPU thread.
    ///
    /// Called by vCPU threads on MMIO VMExits to the control plane region.
    /// Uses atomic load/store — no lock needed.
    pub fn handle_mmio_write(&self, addr: u64, data: &[u8]) {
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
            // Status byte write — delegate to handle_io_status
            self.handle_io_status(vcpu_id, data[0]);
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
            vec![unsafe { ptr::read_volatile(&block.command) }]
        } else {
            vec![0]
        }
    }
}

// SAFETY: ControlPlane uses AtomicU64 for per-vCPU state (inherently Sync)
// and raw pointers to mmap'd memory (volatile reads/writes, no Rust aliasing).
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
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        assert_eq!(cp.state(0), VcpuState::Active(0));

        cp.request_park(0);
        assert_eq!(cp.state(0), VcpuState::Parking(0));
    }

    #[test]
    fn test_handle_mmio_write_park_ack() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.request_park(0);

        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::ParkAck as u8]);

        assert!(cp.check_parked(0));
    }

    #[test]
    fn test_handle_mmio_write_yield() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::Yield as u8]);

        assert!(cp.check_yielded(0));
    }
}
