//! No-op workload stub.
//!
//! Used exclusively when the scenario runner is invoked with
//! `--workload-noop`. The orchestrator wires the noop stub in for
//! every VM slot so the end-to-end plumbing (config parse → snapshot
//! dir → manifest → driver thread join → clean exit) can be validated
//! before the real workload adapters land.
//!
//! The stub intentionally does not boot a VM (returns `None` from
//! `guest_elf`), emits no telemetry, and simply sleeps on the
//! shutdown flag until either the scenario duration elapses or the
//! orchestrator signals stop.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use super::{Workload, WorkloadContext, WorkloadError};

/// Per-VM no-op workload. Just waits out the scenario.
pub struct NoopWorkload {
    scenario_vm_id: String,
}

impl NoopWorkload {
    pub fn new(scenario_vm_id: String) -> Self {
        Self { scenario_vm_id }
    }
}

impl Workload for NoopWorkload {
    fn kind(&self) -> &'static str {
        "noop"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        // Noop mode deliberately skips VM creation so the runner can
        // produce a structurally-valid snapshot without requiring any
        // guest binary to be built.
        None
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        ctx.mark_ready();
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let deadline = anchor.instant + ctx.duration;
        // Poll the stop flag at 50 ms granularity. This is well under
        // the trait's ≤ 2 s shutdown-response budget and keeps the
        // test's wall-clock overhead negligible.
        while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(50));
        }
        eprintln!("[noop] vm={} exit", self.scenario_vm_id);
        Ok(())
    }
}
