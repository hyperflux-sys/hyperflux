//! Adversarial-donor workload adapter.
//!
//! Implements [`Workload`] for the `adversarial_donor` scenario VM slot.
//!
//! ## Design: daemon-managed VM lifecycle
//!
//! Unlike the TPC-H adapter, the adversarial guest binary requires no
//! `attached_dirs` — it is a self-contained compute-busy loop that runs
//! until the VM is destroyed.  The adapter returns `Some(elf_path)` from
//! [`Workload::guest_elf`] so the orchestrator handles VM creation and
//! boot via `ApiCommand::Create` + `ApiCommand::Boot`; the adapter does
//! not touch `hyperflux_vmm` directly.
//!
//! ## Shutdown mechanism
//!
//! The adversarial guest has no cooperative shutdown signal reachable
//! from the host (its `SHUTDOWN` static, if any, is inside the VM's
//! address space).  Termination is via `ApiCommand::Destroy`, which the
//! orchestrator issues after the run phase ends.  The adapter's `run`
//! implementation simply waits for `ctx.stop_flag` or `ctx.duration` to
//! elapse and then returns — the orchestrator does the rest.
//!
//! ## Telemetry
//!
//! The adversarial adapter emits **no** workload-side telemetry records.
//! Harvest events from the Fluxion dataplane (collected by the
//! orchestrator) provide the colocation interference signal for offline
//! colocation evaluator.

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::AdversarialVariant;

// ── AdversarialWorkload ───────────────────────────────────────────────────────

/// Adversarial-donor workload adapter.
///
/// Boots a compute-busy (or lock-holding) guest ELF via the Fluxion daemon
/// and waits passively for the orchestrator's stop signal.  No telemetry
/// is emitted — dataplane harvest events capture the interference.
pub struct AdversarialWorkload {
    /// Adversarial variant (compute_bound | lock_holding).
    variant: AdversarialVariant,
    /// Path to the guest ELF, or `None` if the binary is not found.
    /// When `None`, `guest_elf()` returns `None` → VM skipped gracefully.
    elf_path: Option<PathBuf>,
}

impl AdversarialWorkload {
    /// Construct from scenario config fields.
    ///
    /// Called by [`crate::workloads::DefaultFactory`].
    pub fn new(variant: AdversarialVariant) -> Self {
        let elf_name = variant_elf_name(variant);
        let elf_path = find_adversarial_elf(elf_name);
        if elf_path.is_none() {
            eprintln!(
                "[adversarial] WARNING: {} ELF not found; \
                 adversarial workload will be skipped.\n\
                 Build with: cargo build -p adversarial --bin {} \
                 --target x86_64-unknown-none --release",
                elf_name, elf_name
            );
        }
        Self { variant, elf_path }
    }
}

impl Workload for AdversarialWorkload {
    fn kind(&self) -> &'static str {
        "adversarial_donor"
    }

    /// Return the guest ELF path so the orchestrator boots the VM via the
    /// Fluxion daemon.  Returns `None` only when the binary was not found
    /// at construction time (graceful skip).
    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        self.elf_path.clone()
    }

    /// Wait passively for `ctx.stop_flag` or `ctx.duration` to elapse.
    ///
    /// The adversarial guest runs autonomously inside the VM; this thread
    /// has nothing to drive.  Termination is handled by the orchestrator
    /// via `ApiCommand::Destroy` after this method returns.
    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        ctx.mark_ready();
        if self.elf_path.is_none() {
            eprintln!(
                "[adversarial] vm={} skipping — ELF not available",
                ctx.scenario_vm_id
            );
            return Ok(());
        }

        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let deadline = anchor.instant + ctx.duration;
        // Poll at 100 ms granularity — well under the ≤ 2 s shutdown budget.
        while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(100));
        }

        eprintln!(
            "[adversarial] vm={} variant={:?} done — waiting for orchestrator destroy",
            ctx.scenario_vm_id, self.variant
        );
        Ok(())
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Map an [`AdversarialVariant`] to the guest ELF binary name.
fn variant_elf_name(variant: AdversarialVariant) -> &'static str {
    match variant {
        AdversarialVariant::ComputeBound => "adversarial_donor_compute",
        AdversarialVariant::LockHolding => "adversarial_donor_lock_holding",
    }
}

/// Locate an adversarial guest ELF by name.
///
/// Search order:
/// 1. `ADVERSARIAL_<NAME>_PATH` env var (uppercase, hyphens→underscores).
/// 2. Compile-time path relative to this crate's `CARGO_MANIFEST_DIR`:
///    `../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/<name>`.
fn find_adversarial_elf(name: &str) -> Option<PathBuf> {
    let env_key = format!("ADVERSARIAL_{}_PATH", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&env_key) {
        let pb = PathBuf::from(&p);
        if pb.exists() {
            return Some(pb);
        }
        eprintln!(
            "[adversarial] WARNING: env {}={} not found on disk",
            env_key, p
        );
    }

    // Guest-apps are declared as `[[example]]` entries in
    // `hyperflux-guest-apps/Cargo.toml`, so cargo emits their ELFs under
    // `target/x86_64-unknown-none/release/examples/` — not directly in
    // `release/`. Matches the path convention used by `lc.rs`.
    let candidate = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples")
        .join(name);
    if candidate.exists() {
        return Some(candidate);
    }

    None
}
