//! Optional runtime-resume collection. Ownership decisions never depend on it.
use super::{Dataplane, HarvestContext, VmStatus, set_thread_affinity_to_cores};
use hyperflux_common::metrics::tsc_to_ns;
use hyperflux_common::telemetry::HarvestSink;
use hyperflux_common::{ControlCommand, ControlStatus};
use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::host_tsc::host_tsc_now_fence;
use serde::Serialize;
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, mpsc};
use tracing::{error, warn};
use uuid::Uuid;

const MAX_PENDING: usize = 256;
const OUTPUT_CAPACITY: usize = 4096;
const TIMEOUT_NS: u64 = 100_000_000;

#[derive(Serialize)]
struct Record {
    kind: &'static str,
    schema_version: u32,
    harvest_id: u64,
    daemon_uuid: Uuid,
    donor_vcpu: usize,
    token: u64,
    donor_vm_id: u32,
    recipient_vm_id: u32,
    recipient_incarnation: Uuid,
    recipient_vcpu: usize,
    core_id: usize,
    backend: &'static str,
    endpoint: &'static str,
    outcome: &'static str,
    start_tsc: u64,
    host_end_tsc: Option<u64>,
    observed_tsc: Option<u64>,
    last_unobserved_tsc: u64,
    guest_resume_tsc_raw: Option<u64>,
    guest_to_host_tsc_offset: i64,
    guest_resume_host_tsc: Option<u64>,
    guest_clock_status: &'static str,
    host_tsc_khz: u64,
    forced_preemption_proven: bool,
}
struct Pending {
    record: Record,
    staged: bool,
}

#[doc(hidden)]
pub struct RuntimeTransfers {
    pending: Vec<Pending>,
    next_token: u64,
    sender: Option<SyncSender<String>>,
    writer: Option<std::thread::JoinHandle<u64>>,
    dropped: u64,
    sink: Arc<dyn HarvestSink>,
    daemon_uuid: Uuid,
}
impl RuntimeTransfers {
    pub(super) fn new(sink: Arc<dyn HarvestSink>, control_core: usize, daemon_uuid: Uuid) -> Self {
        let (sender, receiver) = mpsc::sync_channel::<String>(OUTPUT_CAPACITY);
        let output = sink.clone();
        let writer = std::thread::Builder::new().name("transfer-telemetry".into()).spawn(move || {
            // The daemon creates us while pinned to its dataplane CPU. Move
            // disk work to its explicitly configured service CPU.
            if let Err(error) = set_thread_affinity_to_cores(0, &[control_core]) {
                warn!(%error, control_core, "cannot place transfer telemetry writer");
            }
            let mut errors = 0u64;
            for line in receiver {
                if let Err(error) = output.emit_runtime_transfer(&line) {
                    errors += 1;
                    error!(%error, "runtime transfer telemetry write failed; collection incomplete");
                }
            }
            errors
        }).expect("start transfer telemetry writer");
        Self {
            pending: Vec::with_capacity(MAX_PENDING),
            next_token: 1,
            sender: Some(sender),
            writer: Some(writer),
            dropped: 0,
            sink,
            daemon_uuid,
        }
    }
    fn emit(&mut self, record: &Record) {
        let line = serde_json::to_string(record).expect("serialize transfer record");
        if let Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) =
            self.sender.as_ref().unwrap().try_send(line)
        {
            self.dropped += 1;
            warn!(
                harvest_id = record.harvest_id,
                dropped = self.dropped,
                "runtime transfer output overflow; record lost"
            );
        }
    }
}
impl Drop for RuntimeTransfers {
    fn drop(&mut self) {
        self.sender.take();
        let write_errors = self
            .writer
            .take()
            .map(|writer| writer.join().unwrap_or(u64::MAX))
            .unwrap_or(0);
        // Teardown only: publish explicit accounting even when the queue filled.
        let line = serde_json::json!({"kind":"runtime_transfer_collection", "schema_version":1, "dropped_records":self.dropped, "write_errors":write_errors, "daemon_uuid":self.daemon_uuid});
        if let Err(error) = self.sink.emit_runtime_transfer(&line.to_string()) {
            error!(%error, "runtime transfer collection accounting write failed");
        }
    }
}

impl Dataplane {
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_poll_runtime_transfers(&mut self) {
        self.poll_runtime_transfers();
    }
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_drain_runtime_transfers(&mut self) {
        self.drain_runtime_transfers();
    }

    pub(super) fn begin_runtime_transfer(
        &mut self,
        ctx: &HarvestContext,
        decision: &hyperflux_vmm::orchestrator::ReallocationDecision,
    ) {
        if self.runtime_transfers.is_none() {
            return;
        }
        // Snapshot older evidence before superseding its slot.
        self.poll_runtime_transfers();
        let recipient = self
            .vms
            .iter()
            .position(|vm| vm.id == decision.recipient_vm)
            .unwrap();
        self.close_runtime_lane(recipient, decision.recipient_vcpu, "superseded");
        let vm = &self.vms[recipient];
        let slot = vm.vm.runtime_transfer(decision.recipient_vcpu);
        let tracker = self.runtime_transfers.as_mut().unwrap();
        let token = tracker.next_token;
        tracker.next_token = if token == 0 {
            0
        } else {
            token.checked_add(1).unwrap_or(0)
        };
        let mut record = Record {
            kind: "runtime_transfer",
            schema_version: 2,
            harvest_id: ctx.harvest_id,
            daemon_uuid: self.daemon_uuid,
            donor_vcpu: decision.donor_vcpu,
            token,
            donor_vm_id: ctx.donor_vm_id,
            recipient_vm_id: ctx.recipient_vm_id,
            recipient_incarnation: vm.uuid,
            recipient_vcpu: decision.recipient_vcpu,
            core_id: decision.core_id,
            backend: if self.kflux.is_some() {
                "kflux"
            } else {
                "affinity"
            },
            endpoint: "guest_runtime_resume",
            outcome: "started",
            start_tsc: ctx.harvest_start_tsc,
            host_end_tsc: None,
            observed_tsc: None,
            last_unobserved_tsc: ctx.harvest_start_tsc,
            guest_resume_tsc_raw: None,
            // Host-owned, per-vCPU KVM offset; never trust guest metrics metadata.
            guest_to_host_tsc_offset: vm.vm.tsc_offsets()[decision.recipient_vcpu],
            guest_resume_host_tsc: None,
            guest_clock_status: "not_observed",
            host_tsc_khz: self.host_tsc_khz.get(),
            forced_preemption_proven: false,
        };
        let state = vm.control.vcpu_state(decision.recipient_vcpu);
        let status = vm.control.check_status(decision.recipient_vcpu);
        let clean = matches!(
            (state, status),
            (VcpuState::Parked, ControlStatus::ParkAck)
                | (VcpuState::Yielded, ControlStatus::Yield)
        );
        record.outcome = if token == 0 {
            "token_exhausted"
        } else if !slot.supported() {
            "unsupported_guest"
        } else if !clean
            || vm.control.check_command(decision.recipient_vcpu) != ControlCommand::None
        {
            "recipient_not_quiescent"
        } else if tracker.pending.len() == MAX_PENDING {
            "pending_capacity"
        } else {
            "started"
        };
        tracker.emit(&record);
        if record.outcome == "started" {
            slot.arm(token);
            tracker.pending.push(Pending {
                record,
                staged: false,
            });
        }
    }

    pub(super) fn close_runtime_lane(&mut self, vm_idx: usize, vcpu: usize, reason: &'static str) {
        let Some(tracker) = self.runtime_transfers.as_ref() else {
            return;
        };
        let uuid = self.vms[vm_idx].uuid;
        let ids: Vec<_> = tracker
            .pending
            .iter()
            .filter(|p| p.record.recipient_incarnation == uuid && p.record.recipient_vcpu == vcpu)
            .map(|p| p.record.harvest_id)
            .collect();
        for id in ids {
            self.finish_runtime_transfer(id, reason);
        }
    }

    pub(super) fn prepare_runtime_wake(&mut self, vm_idx: usize, vcpu: usize) {
        self.poll_runtime_transfers();
        let Some(tracker) = self.runtime_transfers.as_mut() else {
            return;
        };
        let uuid = self.vms[vm_idx].uuid;
        if let Some(p) = tracker
            .pending
            .iter_mut()
            .find(|p| p.record.recipient_incarnation == uuid && p.record.recipient_vcpu == vcpu)
        {
            if p.staged {
                self.close_runtime_lane(vm_idx, vcpu, "superseded");
            } else {
                p.staged = true;
            }
        }
    }

    pub(super) fn finish_runtime_transfer(&mut self, id: u64, reason: &'static str) {
        let Some(tracker) = self.runtime_transfers.as_mut() else {
            return;
        };
        let Some(index) = tracker
            .pending
            .iter()
            .position(|p| p.record.harvest_id == id)
        else {
            return;
        };
        let mut p = tracker.pending.swap_remove(index);
        if let Some(vm) = self
            .vms
            .iter()
            .find(|vm| vm.uuid == p.record.recipient_incarnation)
        {
            vm.vm.runtime_transfer(p.record.recipient_vcpu).arm(0);
        }
        p.record.outcome = reason;
        tracker.emit(&p.record);
    }

    pub(super) fn runtime_transfer_host_complete(&mut self, id: u64) {
        if let Some(tracker) = self.runtime_transfers.as_mut() {
            if let Some(p) = tracker
                .pending
                .iter_mut()
                .find(|p| p.record.harvest_id == id)
            {
                p.record.host_end_tsc = Some(host_tsc_now_fence());
            }
        }
    }

    pub(super) fn poll_runtime_transfers(&mut self) {
        let Some(tracker) = self.runtime_transfers.as_mut() else {
            return;
        };
        let mut finished = Vec::new();
        // At most MAX_PENDING single-pass atomic reads, never spin for a guest.
        for p in &mut tracker.pending {
            let r = &mut p.record;
            let Some(vm) = self
                .vms
                .iter()
                .find(|vm| vm.uuid == r.recipient_incarnation)
            else {
                finished.push((r.harvest_id, "vm_destroyed"));
                continue;
            };
            if r.observed_tsc.is_none() {
                let before = host_tsc_now_fence();
                let observed = vm.vm.runtime_transfer(r.recipient_vcpu).observed(r.token);
                let now = host_tsc_now_fence();
                if let Some(tsc) = observed {
                    r.observed_tsc = Some(now);
                    r.guest_resume_tsc_raw = Some(tsc);
                    let (mapped, status) =
                        map_guest_resume(tsc, r.guest_to_host_tsc_offset, r.start_tsc, now);
                    r.guest_resume_host_tsc = Some(mapped);
                    r.guest_clock_status = status;
                } else {
                    r.last_unobserved_tsc = before;
                }
            }
            if r.observed_tsc.is_some() && r.host_end_tsc.is_some() {
                finished.push((r.harvest_id, "observed"));
            } else if matches!(vm.status, VmStatus::Stopped | VmStatus::Faulted) {
                finished.push((r.harvest_id, "vm_stopped"));
            } else if tsc_to_ns(
                host_tsc_now_fence().saturating_sub(r.start_tsc),
                r.host_tsc_khz,
            ) >= TIMEOUT_NS
            {
                finished.push((r.harvest_id, "timeout"));
            }
        }
        for (id, reason) in finished {
            self.finish_runtime_transfer(id, reason);
        }
    }

    pub(super) fn drain_runtime_transfers(&mut self) {
        self.poll_runtime_transfers();
        while let Some(id) = self
            .runtime_transfers
            .as_ref()
            .and_then(|t| t.pending.first())
            .map(|p| p.record.harvest_id)
        {
            self.finish_runtime_transfer(id, "shutdown");
        }
        self.runtime_transfers.take();
    }
}

// This VMM never enables TSC scaling or rewrites guest TSC after creation.
// Preserve invalid mappings as evidence, but exclude them from guest latency.
fn map_guest_resume(raw: u64, offset: i64, start: u64, observed: u64) -> (u64, &'static str) {
    let mapped = raw.wrapping_add(offset as u64);
    let status = if mapped < start {
        "before_actuation"
    } else if mapped > observed {
        "after_observation"
    } else {
        "valid"
    };
    (mapped, status)
}

#[cfg(test)]
mod clock_tests {
    use super::map_guest_resume;

    #[test]
    fn guest_endpoint_is_independent_of_poll_delay() {
        assert_eq!(map_guest_resume(80, 100, 150, 200), (180, "valid"));
        assert_eq!(map_guest_resume(80, 100, 150, 9000), (180, "valid"));
        assert_eq!(map_guest_resume(280, -100, 150, 200), (180, "valid"));
        assert_eq!(
            map_guest_resume(u64::MAX - 19, 200, 150, 200),
            (180, "valid")
        );
    }

    #[test]
    fn inconsistent_clock_mapping_is_explicit() {
        assert_eq!(
            map_guest_resume(49, 100, 150, 200),
            (149, "before_actuation")
        );
        assert_eq!(
            map_guest_resume(101, 100, 150, 200),
            (201, "after_observation")
        );
    }
}
