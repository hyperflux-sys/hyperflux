//! What the host announces to the guest; see [`hyperflux_common::host_events`].
//!
//! Each vCPU takes the events of the whole VM whenever it looks for work, and wakes the
//! threads that wait for them. So a waiting thread does not depend on the vCPU on which it
//! began to wait, and that vCPU can give its core up.

use hyperflux_common::attached_dir::FILES_EVENT;
use hyperflux_common::host_events::{HOST_EVENTS_BASE, HostEvents};

/// Takes the events that the host has raised and wakes the threads that wait for them.
/// Cheap if there are none.
pub(crate) fn wake_waiting_threads() {
    // SAFETY: the host sets this block up before the VM starts, both sides use it only
    // through atomics, and nothing else is there.
    let events = unsafe { &*(HOST_EVENTS_BASE as *const HostEvents) };
    if events.take() & (1 << FILES_EVENT) != 0 {
        crate::attached_dir::wake_finished_calls();
    }
}
