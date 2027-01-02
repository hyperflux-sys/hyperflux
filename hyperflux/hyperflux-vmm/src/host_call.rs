//! Work that the host does for a guest on the vCPU's own thread.

use std::io;

/// A call from the guest that the host works on, such as a file read.
///
/// The work runs on the vCPU's core, and the host may want that core for another vCPU
/// meanwhile. The thread can lose it only in [`Self::step`], and then goes on when the vCPU
/// has a core again. So a handler never works on a core that its VM does not have.
///
/// A handler may not make system calls that can sleep: nobody else could use the core then.
/// Such calls belong to other threads; see `waiting_threads`.
pub trait HostCall {
    /// Call this between the parts of long work. If the host wants the core back, the
    /// work pauses here.
    ///
    /// Fails if the VM shuts down before the vCPU gets a core. The handler should then
    /// return.
    fn step(&mut self) -> io::Result<()>;
}

/// A call to a VM that keeps its cores.
pub struct OnFixedCore;

impl HostCall for OnFixedCore {
    fn step(&mut self) -> io::Result<()> {
        Ok(())
    }
}
