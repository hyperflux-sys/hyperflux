//! Work that the host does for a guest on the vCPU's own thread.

use std::io;

/// A call from the guest that the host works on, such as a file read.
///
/// The work runs on the vCPU's core, and the host may want that core for another vCPU
/// meanwhile. The handler says where it can lose it: in [`Self::wait`] and in
/// [`Self::step`]. If it does, it goes on only when the vCPU has a core again. So a
/// handler never works on a core that its VM does not have.
///
/// Both functions fail if the VM shuts down before the vCPU gets a core. The handler
/// should then return.
pub trait HostCall {
    /// Make a system call that can sleep, for example until a disk answers. Its core can go
    /// to another vCPU meanwhile. The work before and after the system call does not belong
    /// in here.
    fn wait(&mut self, system_call: &mut dyn FnMut()) -> io::Result<()>;

    /// Call this between the parts of long work. If the host wants the core back, the
    /// work pauses here.
    fn step(&mut self) -> io::Result<()>;
}

/// A call to a VM that keeps its cores.
pub struct OnFixedCore;

impl HostCall for OnFixedCore {
    fn wait(&mut self, system_call: &mut dyn FnMut()) -> io::Result<()> {
        system_call();
        Ok(())
    }

    fn step(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// [`HostCall::wait`] for a system call with a result.
pub(crate) fn wait_for<T>(
    call: &mut dyn HostCall,
    mut system_call: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut result = None;
    call.wait(&mut || result = Some(system_call()))?;
    result.expect("wait made the system call")
}
