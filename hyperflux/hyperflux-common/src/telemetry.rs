//! Donor-harm telemetry schema for harvest events.
//!
//! Every reallocation site that harvests cores from a donor VM must emit a
//! [`HarvestEvent`] record. The schema is defined here in `hyperflux-common`
//! so the guest (FluxOS), the VMM (hyperflux-vmm), and the daemon (Fluxion)
//! share a single ABI-versioned view over shared memory.
//!
//! Writes are performed by the Fluxion dataplane at harvest-completion time;
//! reads are performed by telemetry consumers once the record is sealed. The
//! struct follows the same `#[repr(C, align(64))]` convention used by the
//! control plane (`VcpuControlBlock`, `RuntimeCapacityBlock`) so the layout
//! is stable across host and guest.
//!
//! The fields answer four questions about each harvest:
//! - Stranded work: `stall_count` should be 0 under HyperFlux full,
//!   non-zero under cooperative-only ablation.
//! - Donor throughput during the harvest: checked via
//!   `donor_throughput_pre` vs `donor_throughput_during`.
//! - Donor recovery time: checked via `recovery_point_tsc` vs `harvest_end_tsc`.
//! - Coverage: every harvest site emits one record; covered by
//!   schema-version pinning.
//!
//! Schema version is bumped whenever any field changes size, is added, or is
//! removed; downstream consumers refuse to parse records with a mismatched
//! `schema_version`. Layout tests in `tests/telemetry_layout.rs` pin field
//! offsets, total size, and alignment so accidental edits fail loudly.

/// Number of in-window donor-throughput samples captured per harvest event.
///
/// `N = 8` covers a 1 ms harvest window at 125 µs sampling cadence (matches
/// the sub-ms sampling target). The choice keeps the full struct at 128
/// bytes = 2 cache lines, a small power-of-two multiple of the cache-line
/// size used elsewhere in `hyperflux-common`.
pub const HARVEST_THROUGHPUT_SAMPLE_COUNT: usize = 8;

/// Shared ABI version for the [`HarvestEvent`] layout.
///
/// Bump this whenever any field is added, removed, or changes size.
/// Downstream telemetry consumers MUST refuse to parse records whose
/// `schema_version` differs from this constant.
///
/// History:
/// - v1: original layout.
/// - v2: added `HarvestEvent::mechanism: u8` at offset 89,
///   shrunk `reserved` to 38 bytes. Layout total/alignment unchanged.
pub const TELEMETRY_SCHEMA_VERSION: u32 = 2;

/// Sentinel value used in [`HarvestEvent::recovery_point_tsc`] when donor
/// throughput has not yet recovered to the recovery threshold at the time the
/// event is emitted.
pub const HARVEST_RECOVERY_PENDING: u64 = u64::MAX;

/// Mechanism used by the harvest actuator to free cores from the donor VM.
///
/// Stamped onto every [`HarvestEvent`] so offline analysis
/// can attribute donor harm to the specific reallocation pathway:
///
/// - `Preemption` (default): the actuator drives the donor vCPU off
///   its core via an IPI-based forced preempt. Used by all production
///   builds in this release.
/// - `Donation` (legacy, ablation only): the actuator waits for the donor
///   vCPU to cooperatively park itself before claiming the core. Retained
///   behind the `harvest-mechanism-donation` Cargo feature on
///   `hyperflux-vmm` for preemption vs donation comparisons.
///
/// The repr is `u8` so the discriminant matches the byte stored in
/// [`HarvestEvent::mechanism`]. Adding a variant is a schema-breaking change
/// and requires a [`TELEMETRY_SCHEMA_VERSION`] bump.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HarvestMechanism {
    /// Cooperative donation pathway (legacy / ablation).
    Donation = 0,
    /// Forced-preempt pathway (default).
    Preemption = 1,
}

impl HarvestMechanism {
    /// snake_case label used in the JSON-Lines emission. Matches the same
    /// hand-rolled style as the rest of [`serialize_harvest_event_jsonl`]
    /// (no serde dep on `hyperflux-common`).
    pub const fn as_str(self) -> &'static str {
        match self {
            HarvestMechanism::Donation => "donation",
            HarvestMechanism::Preemption => "preemption",
        }
    }
}

impl Default for HarvestMechanism {
    fn default() -> Self {
        Self::Preemption
    }
}

/// Per-harvest telemetry record written by the Fluxion dataplane and read by
/// offline telemetry consumers.
///
/// The struct is cache-line aligned (64 B) and occupies exactly two cache
/// lines (128 B) so it can be published atomically with a single store-fence
/// on the trailing `schema_version` field once the rest of the record is
/// filled in. Fields are ordered from largest to smallest to keep padding to
/// a single trailing block.
///
/// Layout (128 bytes total, 64-byte aligned):
/// - Offset   0: `harvest_id`              (u64)
/// - Offset   8: `harvest_start_tsc`       (u64)
/// - Offset  16: `harvest_end_tsc`         (u64)
/// - Offset  24: `recovery_point_tsc`      (u64)
/// - Offset  32: `donor_vm_id`             (u32)
/// - Offset  36: `recipient_vm_id`         (u32)
/// - Offset  40: `donor_throughput_pre`    (u32)
/// - Offset  44: `donor_throughput_post`   (u32)
/// - Offset  48: `stall_count`          (u32)
/// - Offset  52: `schema_version`          (u32)
/// - Offset  56: `donor_throughput_during` ([u32; 8])
/// - Offset  88: `cores_transferred`       (u8)
/// - Offset  89: `mechanism`               (u8)         — schema v2
/// - Offset  90: `reserved`                ([u8; 38])
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HarvestEvent {
    /// Monotonic counter of harvest events on this host.
    pub harvest_id: u64,
    /// TSC at forced-park entry (start of the harvest window).
    pub harvest_start_tsc: u64,
    /// TSC at recipient activation completion (end of the harvest window).
    pub harvest_end_tsc: u64,
    /// TSC of the first sample where donor throughput met the recovery
    /// threshold (>= 95% of `donor_throughput_pre` for >= 3 consecutive
    /// samples). [`HARVEST_RECOVERY_PENDING`] if not yet recovered when the
    /// event is emitted.
    pub recovery_point_tsc: u64,

    /// VM ID of the donor (cores harvested from).
    pub donor_vm_id: u32,
    /// VM ID of the recipient (cores granted to).
    pub recipient_vm_id: u32,
    /// Donor throughput sampled immediately before harvest entry.
    pub donor_throughput_pre: u32,
    /// Donor throughput sampled immediately after harvest exit.
    pub donor_throughput_post: u32,
    /// Count of runnable uThreads stranded by the harvest.
    ///
    /// Must be 0 under HyperFlux full; expected non-zero under the
    /// cooperative-only ablation.
    pub stall_count: u32,
    /// Schema version; initialized to [`TELEMETRY_SCHEMA_VERSION`].
    pub schema_version: u32,

    /// In-window donor-throughput samples; see [`HARVEST_THROUGHPUT_SAMPLE_COUNT`].
    pub donor_throughput_during: [u32; HARVEST_THROUGHPUT_SAMPLE_COUNT],

    /// Number of cores transferred in this harvest event.
    pub cores_transferred: u8,
    /// Mechanism used by the actuator to free this core from the donor.
    /// Discriminant of [`HarvestMechanism`]: `0` = `Donation` (legacy
    /// ablation), `1` = `Preemption` (default). Stamped by the
    /// dataplane actuator at emission time
    /// (the policy layer never sets this field).
    pub mechanism: u8,
    /// Reserved padding; keeps the struct at 128 bytes and reserves extension
    /// budget for future fields without a schema bump-for-padding.
    pub reserved: [u8; 38],
}

impl HarvestEvent {
    /// Size of the record in bytes; pinned by the layout test.
    pub const BYTE_LEN: usize = 128;

    /// Create a zeroed event with `schema_version` set to the current ABI.
    ///
    /// Callers fill in the remaining fields before publishing the record.
    pub const fn new() -> Self {
        Self {
            harvest_id: 0,
            harvest_start_tsc: 0,
            harvest_end_tsc: 0,
            recovery_point_tsc: HARVEST_RECOVERY_PENDING,
            donor_vm_id: 0,
            recipient_vm_id: 0,
            donor_throughput_pre: 0,
            donor_throughput_post: 0,
            stall_count: 0,
            schema_version: TELEMETRY_SCHEMA_VERSION,
            donor_throughput_during: [0u32; HARVEST_THROUGHPUT_SAMPLE_COUNT],
            cores_transferred: 0,
            // Default to the production mechanism (Preemption = 1). The dataplane
            // actuator overrides this under the `harvest-mechanism-donation`
            // ablation feature.
            mechanism: HarvestMechanism::Preemption as u8,
            reserved: [0u8; 38],
        }
    }
}

impl Default for HarvestEvent {
    fn default() -> Self {
        Self::new()
    }
}

// Compile-time layout pins. Runtime tests in `tests/telemetry_layout.rs`
// cover the same invariants and additionally pin every field offset.
const _: () = assert!(core::mem::size_of::<HarvestEvent>() == HarvestEvent::BYTE_LEN);
const _: () = assert!(core::mem::align_of::<HarvestEvent>() == 64);
const _: () = assert!(TELEMETRY_SCHEMA_VERSION == 2);
// Pin the new field's offset so a careless reordering of `cores_transferred`
// and `mechanism` (the only u8 fields) fails to compile rather than at the
// runtime layout test.
const _: () = assert!(core::mem::offset_of!(HarvestEvent, cores_transferred) == 88);
const _: () = assert!(core::mem::offset_of!(HarvestEvent, mechanism) == 89);
const _: () = assert!(core::mem::offset_of!(HarvestEvent, reserved) == 90);

// ---------------------------------------------------------------------------
// Unified-log emission.
//
// The `HarvestSink` trait + `JsonlSink` impl serialize `HarvestEvent` to the
// per-run JSON-Lines log documented in `docs/reference/telemetry-format.md`.
//
// Writers are hand-rolled (no serde_json) to keep `hyperflux-common` free of
// heavy deps. The JSON key order matches the table in §3.1 of the format doc;
// the `reserved` padding field is intentionally NOT serialized (§3.1 and §7
// of that doc).
//
// Thread-safety: emission happens from many call-sites on the dataplane
// thread today and potentially from other threads in the future. The sink
// wraps its writer in a `Mutex` so the trait object is `Send + Sync` by
// construction.
// ---------------------------------------------------------------------------

/// Serialize a [`HarvestEvent`] into the unified-log JSON line form (without
/// the trailing newline). Available in both `std` and `no_std` builds because
/// the helper uses only `core::fmt` and a caller-owned string buffer.
///
/// `rdtsc_at_emit` is supplied by the caller — `hyperflux-common` deliberately
/// does not reach for a TSC primitive so this helper stays dependency-free.
/// In practice the Fluxion dataplane passes `host_tsc_now_fence()` at the
/// point of emission.
///
/// Emits a single `schema_version` key per record (per the format doc §6)
/// — the outer common field and the struct's inner field
/// collapse to one value, which must always equal
/// [`TELEMETRY_SCHEMA_VERSION`].
///
/// `failure_reason` is present only on records of failed transfers.
pub fn serialize_harvest_event_jsonl(
    event: &HarvestEvent,
    rdtsc_at_emit: u64,
    failure_reason: Option<&str>,
    out: &mut alloc::string::String,
) {
    use core::fmt::Write as _;
    let _ = write!(
        out,
        "{{\"kind\":\"harvest_event\",\"schema_version\":{sv},\"rdtsc_at_emit\":{rdtsc},\
         \"harvest_id\":{hid},\"harvest_start_tsc\":{hs},\"harvest_end_tsc\":{he},\
         \"recovery_point_tsc\":{rp},\"donor_vm_id\":{dv},\"recipient_vm_id\":{rv},\
         \"donor_throughput_pre\":{tpre},\"donor_throughput_post\":{tpost},\
         \"stall_count\":{stall},\"donor_throughput_during\":[",
        sv = event.schema_version,
        rdtsc = rdtsc_at_emit,
        hid = event.harvest_id,
        hs = event.harvest_start_tsc,
        he = event.harvest_end_tsc,
        rp = event.recovery_point_tsc,
        dv = event.donor_vm_id,
        rv = event.recipient_vm_id,
        tpre = event.donor_throughput_pre,
        tpost = event.donor_throughput_post,
        stall = event.stall_count,
    );
    for (i, sample) in event.donor_throughput_during.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", sample);
    }
    // Map the on-wire u8 mechanism back to the snake_case label used by
    // offline analysis. Unknown discriminants (forwards-compat from a later
    // schema) round-trip as the literal "unknown" so consumers can flag the
    // record without parsing failure.
    let mechanism_str = match event.mechanism {
        x if x == HarvestMechanism::Donation as u8 => HarvestMechanism::Donation.as_str(),
        x if x == HarvestMechanism::Preemption as u8 => HarvestMechanism::Preemption.as_str(),
        _ => "unknown",
    };
    let _ = write!(
        out,
        "],\"cores_transferred\":{ct},\"mechanism\":\"{mech}\"",
        ct = event.cores_transferred,
        mech = mechanism_str,
    );
    if let Some(reason) = failure_reason {
        let _ = write!(out, ",\"failure_reason\":\"{reason}\"");
    }
    out.push('}');
    // Intentionally NOT emitting `event.reserved` ([u8; 38]): that field is
    // cache-line padding (see `HarvestEvent` doc comment §Layout) and would
    // otherwise leak 38 zero bytes into every record. Format doc §3.1 and §7
    // pin this decision.
}

#[cfg(feature = "std")]
extern crate alloc;
#[cfg(not(feature = "std"))]
extern crate alloc;

/// Trait object interface for harvest-event emission.
///
/// Implementations MUST be `Send + Sync`. Fluxion emits harvest events on its
/// dataplane thread, once per core it moves, so an implementation should not
/// block on I/O for each event.
#[cfg(feature = "std")]
pub trait HarvestSink: Send + Sync {
    fn runtime_transfer_enabled(&self) -> bool {
        false
    }
    fn emit_runtime_transfer(&self, _line: &str) -> std::io::Result<()> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "runtime transfer sink unsupported",
        ))
    }

    /// Append one harvest event to the sink. `rdtsc_at_emit` is the host TSC
    /// sampled at the moment the caller decided to emit.
    fn emit(&self, rdtsc_at_emit: u64, event: &HarvestEvent) -> std::io::Result<()>;

    /// Append the event of a failed transfer. `reason` is a fixed identifier.
    /// The default drops it for sinks that only look at the event.
    fn emit_failure(
        &self,
        rdtsc_at_emit: u64,
        event: &HarvestEvent,
        reason: &'static str,
    ) -> std::io::Result<()> {
        let _ = reason;
        self.emit(rdtsc_at_emit, event)
    }

    /// Append one periodic allocation-residency snapshot. The default is a
    /// no-op so test sinks that only care about harvest events do not need to
    /// implement the newer observability surface.
    fn emit_allocation_snapshot(
        &self,
        rdtsc_at_emit: u64,
        snapshot: &AllocationSnapshot<'_>,
    ) -> std::io::Result<()> {
        let _ = (rdtsc_at_emit, snapshot);
        Ok(())
    }

    /// Append one periodic core-policy snapshot. The default is a no-op so
    /// sinks that only care about harvest events do not need to implement the
    /// newer observability surface.
    fn emit_policy_snapshot(
        &self,
        rdtsc_at_emit: u64,
        snapshot: &PolicySnapshot,
    ) -> std::io::Result<()> {
        let _ = (rdtsc_at_emit, snapshot);
        Ok(())
    }

    /// Write out any records the sink still buffers. The default is a no-op
    /// for sinks that do not buffer.
    fn flush(&self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Open (or create) a telemetry log in append mode, creating any missing
/// parent directories.
#[cfg(feature = "std")]
pub fn open_log<P: AsRef<std::path::Path>>(path: P) -> std::io::Result<std::fs::File> {
    let p = path.as_ref();
    if let Some(parent) = p.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(p)
}

/// Encodes telemetry records as JSON Lines and writes them to a writer.
///
/// [`JsonlSink::open`] writes to a log file and flushes every record, so a
/// mid-run crash keeps each published record on disk. [`JsonlSink::batched`]
/// is for a caller that emits harvest events on a latency-critical thread:
/// those stay in the buffer until it fills or the next periodic record
/// flushes it.
#[cfg(feature = "std")]
pub struct JsonlSink {
    runtime_transfer_enabled: std::sync::atomic::AtomicBool,
    inner: std::sync::Mutex<std::io::BufWriter<Box<dyn std::io::Write + Send>>>,
    flush_harvest_events: bool,
}

#[cfg(feature = "std")]
impl JsonlSink {
    pub fn enable_runtime_transfers(&self) {
        self.runtime_transfer_enabled
            .store(true, core::sync::atomic::Ordering::Relaxed);
    }

    /// Open (or create) the telemetry log at `path` with [`open_log`]. Every
    /// record is flushed as soon as it is written.
    pub fn open<P: AsRef<std::path::Path>>(path: P) -> std::io::Result<Self> {
        Ok(Self::with_writer(open_log(path)?, true))
    }

    /// A sink over any writer, which receives whole records. A harvest event
    /// is written out with the next allocation or policy snapshot, when the
    /// buffer fills, on [`JsonlSink::flush`] or on drop. Fluxion moves thousands
    /// of cores a second on its dataplane thread, where handing over each
    /// event separately is too expensive.
    pub fn batched(writer: impl std::io::Write + Send + 'static) -> Self {
        Self::with_writer(writer, false)
    }

    fn with_writer(
        writer: impl std::io::Write + Send + 'static,
        flush_harvest_events: bool,
    ) -> Self {
        Self {
            runtime_transfer_enabled: std::sync::atomic::AtomicBool::new(false),
            inner: std::sync::Mutex::new(std::io::BufWriter::new(Box::new(writer))),
            flush_harvest_events,
        }
    }

    /// Write out everything buffered.
    pub fn flush(&self) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut guard = self
            .inner
            .lock()
            .expect("telemetry JsonlSink mutex poisoned");
        guard.flush()
    }

    fn write_harvest_event(
        &self,
        rdtsc_at_emit: u64,
        event: &HarvestEvent,
        failure_reason: Option<&str>,
    ) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut line = alloc::string::String::with_capacity(512);
        serialize_harvest_event_jsonl(event, rdtsc_at_emit, failure_reason, &mut line);
        line.push('\n');
        let mut guard = self
            .inner
            .lock()
            .expect("telemetry JsonlSink mutex poisoned");
        guard.write_all(line.as_bytes())?;
        if self.flush_harvest_events {
            guard.flush()?;
        }
        Ok(())
    }
}

#[cfg(feature = "std")]
impl HarvestSink for JsonlSink {
    fn runtime_transfer_enabled(&self) -> bool {
        self.runtime_transfer_enabled
            .load(core::sync::atomic::Ordering::Relaxed)
    }
    fn emit_runtime_transfer(&self, line: &str) -> std::io::Result<()> {
        use std::io::Write;
        let mut guard = self.inner.lock().expect("telemetry sink poisoned");
        guard.write_all(line.as_bytes())?;
        guard.write_all(b"\n")?;
        guard.flush()
    }

    fn emit(&self, rdtsc_at_emit: u64, event: &HarvestEvent) -> std::io::Result<()> {
        self.write_harvest_event(rdtsc_at_emit, event, None)
    }

    fn emit_failure(
        &self,
        rdtsc_at_emit: u64,
        event: &HarvestEvent,
        reason: &'static str,
    ) -> std::io::Result<()> {
        self.write_harvest_event(rdtsc_at_emit, event, Some(reason))
    }

    fn emit_allocation_snapshot(
        &self,
        rdtsc_at_emit: u64,
        snapshot: &AllocationSnapshot<'_>,
    ) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut line = alloc::string::String::with_capacity(512);
        serialize_allocation_snapshot_jsonl(snapshot, rdtsc_at_emit, &mut line);
        line.push('\n');
        let mut guard = self
            .inner
            .lock()
            .expect("telemetry JsonlSink mutex poisoned");
        guard.write_all(line.as_bytes())?;
        guard.flush()
    }

    fn emit_policy_snapshot(
        &self,
        rdtsc_at_emit: u64,
        snapshot: &PolicySnapshot,
    ) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut line = alloc::string::String::with_capacity(512);
        serialize_policy_snapshot_jsonl(snapshot, rdtsc_at_emit, &mut line);
        line.push('\n');
        let mut guard = self
            .inner
            .lock()
            .expect("telemetry JsonlSink mutex poisoned");
        guard.write_all(line.as_bytes())?;
        guard.flush()
    }

    fn flush(&self) -> std::io::Result<()> {
        JsonlSink::flush(self)
    }
}

// ---------------------------------------------------------------------------
// AllocationSnapshot — periodic scheduler-owned core-residency telemetry.
//
// Harvest events answer "a core moved here"; allocation snapshots answer
// "what allocation did the VM actually reside on over time". Keeping this as
// an additive record kind avoids overloading harvest_event with workload or
// residency semantics.
// ---------------------------------------------------------------------------

/// Schema version for [`AllocationSnapshot`] NDJSON records.
///
/// Bump whenever a field is renamed, removed, changes type, or changes
/// meaning. New additive fields may stay on v1 per the unified-log rules.
pub const ALLOCATION_SNAPSHOT_SCHEMA_VERSION: u32 = 2;

/// Periodic host-side view of one VM's core residency and pressure signals.
///
/// This is not shared-memory ABI; it is an on-disk analysis record emitted by
/// Fluxion's dataplane at a coarse cadence.
pub struct AllocationSnapshot<'a> {
    pub vm_id: usize,
    pub priority: &'a str,
    pub status: &'a str,
    pub startup_pending: bool,
    pub guaranteed_cores: usize,
    pub num_vcpus: usize,
    pub active_core_count: usize,
    pub active_core_ids: &'a [usize],
    pub dormant_vcpu_count: usize,
    pub yielded_vcpu_count: usize,
    pub parked_vcpu_count: usize,
    pub parking_vcpu_count: usize,
    pub total_runqueue_depth: u32,
    pub avg_queue_delay_ns: u64,
    pub max_queue_delay_ns: u64,
    /// None if any guest lane timing snapshot was unavailable.
    pub max_inactive_queue_delay_ns: Option<u64>,
}

/// Serialize an [`AllocationSnapshot`] to its NDJSON form (no trailing
/// newline). Key order follows the existing hand-rolled telemetry emitters.
pub fn serialize_allocation_snapshot_jsonl(
    snapshot: &AllocationSnapshot<'_>,
    rdtsc_at_emit: u64,
    out: &mut alloc::string::String,
) {
    use core::fmt::Write as _;
    let _ = write!(
        out,
        "{{\"kind\":\"allocation_snapshot\",\"schema_version\":{sv},\
         \"rdtsc_at_emit\":{rdtsc},\"vm_id\":{vm_id},\"priority\":\"{priority}\",\
         \"status\":\"{status}\",\"startup_pending\":{startup},\
         \"guaranteed_cores\":{guaranteed},\"num_vcpus\":{num_vcpus},\
         \"active_core_count\":{active_count},\"active_core_ids\":[",
        sv = ALLOCATION_SNAPSHOT_SCHEMA_VERSION,
        rdtsc = rdtsc_at_emit,
        vm_id = snapshot.vm_id,
        priority = snapshot.priority,
        status = snapshot.status,
        startup = if snapshot.startup_pending {
            "true"
        } else {
            "false"
        },
        guaranteed = snapshot.guaranteed_cores,
        num_vcpus = snapshot.num_vcpus,
        active_count = snapshot.active_core_count,
    );
    for (idx, core_id) in snapshot.active_core_ids.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        let _ = write!(out, "{}", core_id);
    }
    let _ = write!(
        out,
        "],\"dormant_vcpu_count\":{dormant},\"yielded_vcpu_count\":{yielded},\
         \"parked_vcpu_count\":{parked},\"parking_vcpu_count\":{parking},\
         \"total_runqueue_depth\":{runq},\"avg_queue_delay_ns\":{avg_qd},\
         \"max_queue_delay_ns\":{max_qd},\
         \"max_inactive_queue_delay_ns\":",
        dormant = snapshot.dormant_vcpu_count,
        yielded = snapshot.yielded_vcpu_count,
        parked = snapshot.parked_vcpu_count,
        parking = snapshot.parking_vcpu_count,
        runq = snapshot.total_runqueue_depth,
        avg_qd = snapshot.avg_queue_delay_ns,
        max_qd = snapshot.max_queue_delay_ns,
    );
    match snapshot.max_inactive_queue_delay_ns {
        Some(delay) => {
            let _ = write!(out, "{delay}");
        }
        None => out.push_str("null"),
    }
    out.push('}');
}

// ---------------------------------------------------------------------------
// PolicySnapshot — periodic scheduler-policy telemetry.
//
// These counters explain why a core did or did not move. They are host-only
// observability, not shared-memory ABI.
// ---------------------------------------------------------------------------

/// Schema version for [`PolicySnapshot`] NDJSON records.
pub const POLICY_SNAPSHOT_SCHEMA_VERSION: u32 = 1;

/// Cumulative host-side view of core-allocation policy decisions.
pub struct PolicySnapshot {
    pub plan_calls: u64,
    pub lc_congested_ticks: u64,
    pub lc_congested_vm_observations: u64,
    pub lc_pool_grants: u64,
    pub non_lc_pool_grants: u64,
    pub non_lc_pool_suppressed_while_lc_congested: u64,
    pub pool_to_non_lc_while_lc_congested: u64,
    pub lc_harvest_grants: u64,
    pub multi_harvest_grants: u64,
    pub pair_cooldown_blocks: u64,
    pub lc_pair_cooldown_blocks: u64,
    pub min_hold_blocks: u64,
    pub no_donor_surplus_blocks: u64,
    pub donor_floor_blocks: u64,
    pub donor_burst_floor_blocks: u64,
}

/// Serialize a [`PolicySnapshot`] to its NDJSON form (no trailing newline).
pub fn serialize_policy_snapshot_jsonl(
    snapshot: &PolicySnapshot,
    rdtsc_at_emit: u64,
    out: &mut alloc::string::String,
) {
    use core::fmt::Write as _;
    let _ = write!(
        out,
        "{{\"kind\":\"policy_snapshot\",\"schema_version\":{sv},\
         \"rdtsc_at_emit\":{rdtsc},\"plan_calls\":{plan_calls},\
         \"lc_congested_ticks\":{lc_congested_ticks},\
         \"lc_congested_vm_observations\":{lc_congested_vm_observations},\
         \"lc_pool_grants\":{lc_pool_grants},\
         \"non_lc_pool_grants\":{non_lc_pool_grants},\
         \"non_lc_pool_suppressed_while_lc_congested\":{non_lc_pool_suppressed},\
         \"pool_to_non_lc_while_lc_congested\":{pool_to_non_lc},\
         \"lc_harvest_grants\":{lc_harvest_grants},\
         \"multi_harvest_grants\":{multi_harvest_grants},\
         \"pair_cooldown_blocks\":{pair_cooldown_blocks},\
         \"lc_pair_cooldown_blocks\":{lc_pair_cooldown_blocks},\
         \"min_hold_blocks\":{min_hold_blocks},\
         \"no_donor_surplus_blocks\":{no_donor_surplus_blocks},\
         \"donor_floor_blocks\":{donor_floor_blocks},\
         \"donor_burst_floor_blocks\":{donor_burst_floor_blocks}}}",
        sv = POLICY_SNAPSHOT_SCHEMA_VERSION,
        rdtsc = rdtsc_at_emit,
        plan_calls = snapshot.plan_calls,
        lc_congested_ticks = snapshot.lc_congested_ticks,
        lc_congested_vm_observations = snapshot.lc_congested_vm_observations,
        lc_pool_grants = snapshot.lc_pool_grants,
        non_lc_pool_grants = snapshot.non_lc_pool_grants,
        non_lc_pool_suppressed = snapshot.non_lc_pool_suppressed_while_lc_congested,
        pool_to_non_lc = snapshot.pool_to_non_lc_while_lc_congested,
        lc_harvest_grants = snapshot.lc_harvest_grants,
        multi_harvest_grants = snapshot.multi_harvest_grants,
        pair_cooldown_blocks = snapshot.pair_cooldown_blocks,
        lc_pair_cooldown_blocks = snapshot.lc_pair_cooldown_blocks,
        min_hold_blocks = snapshot.min_hold_blocks,
        no_donor_surplus_blocks = snapshot.no_donor_surplus_blocks,
        donor_floor_blocks = snapshot.donor_floor_blocks,
        donor_burst_floor_blocks = snapshot.donor_burst_floor_blocks,
    );
}

// ---------------------------------------------------------------------------
// WorkloadMetric — per-query telemetry record for the TPC-H driver.
//
// Emitted once per successfully parsed query reply by the host-side
// `tpch-driver` binary.  The NDJSON format is intentionally compatible with
// the same log file as HarvestEvent: consumers use the `kind` discriminator
// to route each record type.
//
// Writers are hand-rolled (no serde_json) to keep hyperflux-common free of
// heavy deps, matching the existing HarvestEvent approach.
//
// Backward-compat guarantee: HarvestEvent records already carry
// `"kind":"harvest_event"` at position 0.  WorkloadMetric records carry
// `"kind":"workload_metric"`.  Neither format has changed, so existing
// consumers that read only `harvest_event` records are unaffected.
// ---------------------------------------------------------------------------

/// Schema version for [`WorkloadMetric`] NDJSON records.
///
/// Bump whenever a field is added, removed, or changes meaning.
pub const WORKLOAD_METRIC_SCHEMA_VERSION: u32 = 1;

/// Per-query telemetry record emitted by the host-side TPC-H driver.
///
/// One record is written per successfully parsed query reply.  All TSC fields
/// are guest-side values echoed back in the reply (Q1 echoes the host's
/// `submit_tsc`; Q6 uses its own accept-time TSC).
pub struct WorkloadMetric {
    /// Query target label from the scenario config (e.g. `"q1"`, `"q6"`).
    pub target: alloc::string::String,
    /// Query ID sent in the request (0 for Q6 which does not echo it).
    pub query_id: u32,
    /// Wall-clock round-trip time measured by the driver, in nanoseconds.
    pub rtt_ns: u64,
    /// Guest TSC at accept / echoed host submit_tsc (Q1) or guest accept (Q6).
    pub submit_tsc: u64,
    /// Guest TSC immediately before query computation began.
    pub exec_start_tsc: u64,
    /// Guest TSC immediately after query computation finished.
    pub exec_end_tsc: u64,
    /// Guest TSC immediately before the reply was sent over TCP.
    pub reply_tsc: u64,
}

/// Serialize a [`WorkloadMetric`] to its NDJSON form (no trailing newline).
///
/// `rdtsc_at_emit` is supplied by the caller (driver samples host TSC or uses
/// 0 as a placeholder) so this function stays dependency-free.
///
/// Format (key order mirrors the HarvestEvent format §3.1 convention):
///   `{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":N,...}`
pub fn serialize_workload_metric_jsonl(
    metric: &WorkloadMetric,
    rdtsc_at_emit: u64,
    out: &mut alloc::string::String,
) {
    use core::fmt::Write as _;
    let _ = write!(
        out,
        "{{\"kind\":\"workload_metric\",\"schema_version\":{sv},\
         \"rdtsc_at_emit\":{rdtsc},\"target\":\"{target}\",\
         \"query_id\":{qid},\"rtt_ns\":{rtt},\
         \"submit_tsc\":{sub},\"exec_start_tsc\":{es},\
         \"exec_end_tsc\":{ee},\"reply_tsc\":{rep}}}",
        sv = WORKLOAD_METRIC_SCHEMA_VERSION,
        rdtsc = rdtsc_at_emit,
        target = metric.target,
        qid = metric.query_id,
        rtt = metric.rtt_ns,
        sub = metric.submit_tsc,
        es = metric.exec_start_tsc,
        ee = metric.exec_end_tsc,
        rep = metric.reply_tsc,
    );
}

/// Trait object interface for workload-metric emission.
///
/// Analogous to [`HarvestSink`].  Implementations MUST be `Send + Sync`.
/// Emission is off the latency-critical path (one record per query reply).
#[cfg(feature = "std")]
pub trait WorkloadMetricSink: Send + Sync {
    /// Append one workload metric to the sink. `rdtsc_at_emit` is the host TSC
    /// (or monotonic proxy) sampled at the moment the caller decided to emit.
    fn emit_metric(&self, rdtsc_at_emit: u64, metric: &WorkloadMetric) -> std::io::Result<()>;
}

/// [`WorkloadMetricSink`] impl for [`JsonlSink`]: appends `workload_metric`
/// NDJSON records to the same append-only log file used by [`HarvestSink`].
///
/// Records from both event types coexist in the log; the `kind` field routes
/// each line to its consumer.
#[cfg(feature = "std")]
impl WorkloadMetricSink for JsonlSink {
    fn emit_metric(&self, rdtsc_at_emit: u64, metric: &WorkloadMetric) -> std::io::Result<()> {
        use std::io::Write as _;
        let mut line = alloc::string::String::with_capacity(256);
        serialize_workload_metric_jsonl(metric, rdtsc_at_emit, &mut line);
        line.push('\n');
        let mut guard = self
            .inner
            .lock()
            .expect("telemetry JsonlSink mutex poisoned");
        guard.write_all(line.as_bytes())?;
        guard.flush()
    }
}

// ---------------------------------------------------------------------------
// TimingPoint stub.
//
// Emission is not wired yet. We freeze the struct shape and the
// closed `phase` enum HERE so emission can be wired without re-negotiating
// the format. The stub is gated behind the `timing-emit` Cargo feature,
// defaulted off in this release; the default will flip once
// emission is wired into dataplane + vmm.
//
// See `docs/reference/telemetry-format.md` §3.2 for the shape contract.
// ---------------------------------------------------------------------------

/// Closed set of timing phases recognized by the unified log.
///
/// Adding a variant is a schema-breaking change per
/// `docs/reference/telemetry-format.md` §4 rule 4 and requires a bump of the
/// per-kind `schema_version` for `timing_point` records.
#[cfg(feature = "timing-emit")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimingPhase {
    Activate,
    ParkRequest,
    ParkAck,
    Deactivate,
    FullTransfer,
    DataplaneLoop,
    ForcedPreemptEntry,
    ForcedPreemptExit,
}

/// Reserved timing-point record shape.
///
/// TODO: populate emission at the 8 phases enumerated by
/// [`TimingPhase`]. This struct is the authoritative Rust-side shape; any
/// rename here propagates to `docs/reference/telemetry-format.md` §3.2 in the
/// same commit.
#[cfg(feature = "timing-emit")]
#[derive(Debug, Clone, Copy)]
pub struct TimingPoint {
    pub phase: TimingPhase,
    pub rdtsc_start: u64,
    pub rdtsc_end: u64,
    pub cpu_id: u32,
    pub vcpu_id: u32,
}

#[cfg(all(test, feature = "std"))]
mod emitter_tests {
    use super::*;
    use std::io::{BufRead, BufReader};

    /// A batched sink keeps a harvest event off the disk until something
    /// flushes it; the per-record sink writes it at once.
    #[test]
    fn batched_sink_holds_harvest_events_until_flushed() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "hyperflux-telemetry-batched-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let event = HarvestEvent::new();
        for (name, batched) in [("each.jsonl", false), ("batched.jsonl", true)] {
            let log_path = tmp_dir.join(name);
            let _ = std::fs::remove_file(&log_path);
            let sink = if batched {
                JsonlSink::batched(open_log(&log_path).unwrap())
            } else {
                JsonlSink::open(&log_path).unwrap()
            };
            sink.emit(1, &event).unwrap();
            let written = std::fs::read_to_string(&log_path).unwrap();
            assert_eq!(written.is_empty(), batched, "{name} after emit");
            HarvestSink::flush(&sink).unwrap();
            assert_eq!(
                std::fs::read_to_string(&log_path).unwrap().lines().count(),
                1
            );
            sink.emit(2, &event).unwrap();
            drop(sink);
            assert_eq!(
                std::fs::read_to_string(&log_path).unwrap().lines().count(),
                2
            );
        }
        std::fs::remove_dir_all(&tmp_dir).unwrap();
    }

    /// Round-trip sanity: emit one fake [`HarvestEvent`] → read file back →
    /// parse as JSON (by inspection — this crate has no serde_json dep) →
    /// verify the key fields landed with the right values.
    #[test]
    fn jsonl_sink_round_trip_one_harvest_event() {
        let tmp_dir =
            std::env::temp_dir().join(format!("hyperflux-telemetry-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let log_path = tmp_dir.join("telemetry.jsonl");
        // Remove any stale file from prior test runs.
        let _ = std::fs::remove_file(&log_path);

        let sink = JsonlSink::open(&log_path).expect("JsonlSink::open");

        let mut event = HarvestEvent::new();
        event.harvest_id = 42;
        event.harvest_start_tsc = 1_000_000;
        event.harvest_end_tsc = 1_003_000;
        event.recovery_point_tsc = 1_004_250;
        event.donor_vm_id = 3;
        event.recipient_vm_id = 7;
        event.donor_throughput_pre = 12_800;
        event.donor_throughput_post = 12_540;
        event.stall_count = 0;
        event.donor_throughput_during = [9600, 9420, 9380, 9410, 9500, 9540, 9610, 9650];
        event.cores_transferred = 2;

        sink.emit(1_003_123, &event).expect("emit");
        sink.flush().expect("flush");
        drop(sink);

        let file = std::fs::File::open(&log_path).unwrap();
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "expected one line in {}", log_path.display());
        // No second line expected.
        let mut next = String::new();
        assert_eq!(reader.read_line(&mut next).unwrap(), 0);

        // The file writer terminates each record with a newline.
        assert!(line.ends_with('\n'));
        let line = line.trim_end_matches('\n');

        // Discriminator + common fields.
        assert!(line.starts_with("{\"kind\":\"harvest_event\","));
        assert!(line.contains("\"schema_version\":2"));
        assert!(line.contains("\"rdtsc_at_emit\":1003123"));

        // HarvestEvent fields in §3.1 order.
        assert!(line.contains("\"harvest_id\":42"));
        assert!(line.contains("\"harvest_start_tsc\":1000000"));
        assert!(line.contains("\"harvest_end_tsc\":1003000"));
        assert!(line.contains("\"recovery_point_tsc\":1004250"));
        assert!(line.contains("\"donor_vm_id\":3"));
        assert!(line.contains("\"recipient_vm_id\":7"));
        assert!(line.contains("\"donor_throughput_pre\":12800"));
        assert!(line.contains("\"donor_throughput_post\":12540"));
        assert!(line.contains("\"stall_count\":0"));
        assert!(
            line.contains("\"donor_throughput_during\":[9600,9420,9380,9410,9500,9540,9610,9650]")
        );
        assert!(line.contains("\"cores_transferred\":2"));
        // schema v2: `HarvestEvent::default` (called by `new()`) stamps
        // Preemption (1), so the snake_case label is "preemption".
        assert!(line.contains("\"mechanism\":\"preemption\""));

        // `reserved` padding must NOT be serialized (format doc §3.1, §7).
        assert!(!line.contains("\"reserved\""));

        // Cleanup.
        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_dir(&tmp_dir);
    }

    /// Pending-recovery sentinel serializes as the u64::MAX literal.
    #[test]
    fn harvest_event_serializes_recovery_pending_sentinel() {
        let event = HarvestEvent::new(); // recovery_point_tsc = HARVEST_RECOVERY_PENDING
        let mut out = String::new();
        serialize_harvest_event_jsonl(&event, 0, None, &mut out);
        assert!(
            out.contains("\"recovery_point_tsc\":18446744073709551615"),
            "expected u64::MAX sentinel in: {}",
            out
        );
        assert!(!out.contains("failure_reason"), "unexpected reason: {out}");
    }

    #[test]
    fn failed_harvest_event_carries_its_reason() {
        let mut out = String::new();
        serialize_harvest_event_jsonl(&HarvestEvent::new(), 0, Some("kflux_x"), &mut out);
        assert!(
            out.ends_with(",\"failure_reason\":\"kflux_x\"}"),
            "reason missing: {out}"
        );
    }

    /// Round-trip: emit one WorkloadMetric via JsonlSink → read file back →
    /// verify all fields are present and correctly formatted.
    #[test]
    fn jsonl_sink_round_trip_workload_metric() {
        use std::io::{BufRead, BufReader};

        let tmp_dir =
            std::env::temp_dir().join(format!("hyperflux-wm-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let log_path = tmp_dir.join("workload_metrics.jsonl");
        let _ = std::fs::remove_file(&log_path);

        let sink = JsonlSink::open(&log_path).expect("JsonlSink::open");

        let metric = WorkloadMetric {
            target: String::from("q1"),
            query_id: 7,
            rtt_ns: 125_000,
            submit_tsc: 2_000_000,
            exec_start_tsc: 2_010_000,
            exec_end_tsc: 2_060_000,
            reply_tsc: 2_065_000,
        };
        sink.emit_metric(9_999_999, &metric).expect("emit_metric");
        sink.flush().expect("flush");
        drop(sink);

        let file = std::fs::File::open(&log_path).unwrap();
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "expected one line in {}", log_path.display());
        // No second line expected.
        let mut next = String::new();
        assert_eq!(reader.read_line(&mut next).unwrap(), 0);

        assert!(line.ends_with('\n'));
        let line = line.trim_end_matches('\n');

        // Discriminator + version.
        assert!(line.starts_with("{\"kind\":\"workload_metric\","));
        assert!(line.contains("\"schema_version\":1"));
        assert!(line.contains("\"rdtsc_at_emit\":9999999"));

        // Payload fields.
        assert!(line.contains("\"target\":\"q1\""));
        assert!(line.contains("\"query_id\":7"));
        assert!(line.contains("\"rtt_ns\":125000"));
        assert!(line.contains("\"submit_tsc\":2000000"));
        assert!(line.contains("\"exec_start_tsc\":2010000"));
        assert!(line.contains("\"exec_end_tsc\":2060000"));
        assert!(line.contains("\"reply_tsc\":2065000"));

        // `reserved` / internal fields must NOT appear.
        assert!(!line.contains("\"reserved\""));

        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_dir(&tmp_dir);
    }

    /// Round-trip one allocation snapshot through the harvest sink trait
    /// object. This guards the additive observability path used by Fluxion's
    /// dataplane without changing harvest-event semantics.
    #[test]
    fn jsonl_sink_round_trip_allocation_snapshot() {
        let tmp_dir =
            std::env::temp_dir().join(format!("hyperflux-allocation-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let log_path = tmp_dir.join("allocation.jsonl");
        let _ = std::fs::remove_file(&log_path);

        let sink = JsonlSink::open(&log_path).expect("JsonlSink::open");
        let active_core_ids = [4usize, 7usize];
        let mut snapshot = AllocationSnapshot {
            vm_id: 2,
            priority: "latency_critical",
            status: "running",
            startup_pending: false,
            guaranteed_cores: 2,
            num_vcpus: 4,
            active_core_count: 2,
            active_core_ids: &active_core_ids,
            dormant_vcpu_count: 1,
            yielded_vcpu_count: 0,
            parked_vcpu_count: 1,
            parking_vcpu_count: 0,
            total_runqueue_depth: 9,
            avg_queue_delay_ns: 10_000,
            max_queue_delay_ns: 25_000,
            max_inactive_queue_delay_ns: Some(40_000),
        };

        let sink_obj: &dyn HarvestSink = &sink;
        sink_obj
            .emit_allocation_snapshot(55_555, &snapshot)
            .expect("emit_allocation_snapshot");
        sink.flush().expect("flush");
        drop(sink);

        let file = std::fs::File::open(&log_path).unwrap();
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "expected one line in {}", log_path.display());
        let mut next = String::new();
        assert_eq!(reader.read_line(&mut next).unwrap(), 0);

        let line = line.trim_end_matches('\n');
        assert!(line.starts_with("{\"kind\":\"allocation_snapshot\","));
        assert!(line.contains("\"schema_version\":2"));
        assert!(line.contains("\"rdtsc_at_emit\":55555"));
        assert!(line.contains("\"vm_id\":2"));
        assert!(line.contains("\"priority\":\"latency_critical\""));
        assert!(line.contains("\"status\":\"running\""));
        assert!(line.contains("\"startup_pending\":false"));
        assert!(line.contains("\"active_core_count\":2"));
        assert!(line.contains("\"active_core_ids\":[4,7]"));
        assert!(line.contains("\"dormant_vcpu_count\":1"));
        assert!(line.contains("\"parked_vcpu_count\":1"));
        assert!(line.contains("\"total_runqueue_depth\":9"));
        assert!(line.contains("\"max_queue_delay_ns\":25000"));
        assert!(line.contains("\"max_inactive_queue_delay_ns\":40000"));
        snapshot.max_inactive_queue_delay_ns = None;
        let mut missing = String::new();
        serialize_allocation_snapshot_jsonl(&snapshot, 55_556, &mut missing);
        assert!(missing.contains("\"schema_version\":2"));
        assert!(missing.contains("\"max_inactive_queue_delay_ns\":null"));
        snapshot.max_inactive_queue_delay_ns = Some(0);
        missing.clear();
        serialize_allocation_snapshot_jsonl(&snapshot, 55_557, &mut missing);
        assert!(missing.contains("\"max_inactive_queue_delay_ns\":0"));

        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_dir(&tmp_dir);
    }

    #[test]
    fn jsonl_sink_round_trip_policy_snapshot() {
        let tmp_dir =
            std::env::temp_dir().join(format!("hyperflux-policy-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let log_path = tmp_dir.join("policy.jsonl");
        let _ = std::fs::remove_file(&log_path);

        let sink = JsonlSink::open(&log_path).expect("JsonlSink::open");
        let snapshot = PolicySnapshot {
            plan_calls: 10,
            lc_congested_ticks: 8,
            lc_congested_vm_observations: 9,
            lc_pool_grants: 4,
            non_lc_pool_grants: 1,
            non_lc_pool_suppressed_while_lc_congested: 3,
            pool_to_non_lc_while_lc_congested: 0,
            lc_harvest_grants: 5,
            multi_harvest_grants: 2,
            pair_cooldown_blocks: 7,
            lc_pair_cooldown_blocks: 0,
            min_hold_blocks: 6,
            no_donor_surplus_blocks: 11,
            donor_floor_blocks: 12,
            donor_burst_floor_blocks: 13,
        };

        let sink_obj: &dyn HarvestSink = &sink;
        sink_obj
            .emit_policy_snapshot(66_666, &snapshot)
            .expect("emit_policy_snapshot");
        sink.flush().expect("flush");
        drop(sink);

        let file = std::fs::File::open(&log_path).unwrap();
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "expected one line in {}", log_path.display());
        let mut next = String::new();
        assert_eq!(reader.read_line(&mut next).unwrap(), 0);

        let line = line.trim_end_matches('\n');
        assert!(line.starts_with("{\"kind\":\"policy_snapshot\","));
        assert!(line.contains("\"schema_version\":1"));
        assert!(line.contains("\"rdtsc_at_emit\":66666"));
        assert!(line.contains("\"lc_congested_ticks\":8"));
        assert!(line.contains("\"non_lc_pool_suppressed_while_lc_congested\":3"));
        assert!(line.contains("\"multi_harvest_grants\":2"));
        assert!(line.contains("\"donor_floor_blocks\":12"));
        assert!(line.contains("\"donor_burst_floor_blocks\":13"));

        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_dir(&tmp_dir);
    }

    /// WorkloadMetric and HarvestEvent records coexist in the same log file
    /// without interference.  Verifies that the `kind` discriminator correctly
    /// separates the two record types (format doc §3).
    #[test]
    fn harvest_and_workload_metric_coexist_in_same_log() {
        use std::io::{BufRead, BufReader};

        let tmp_dir =
            std::env::temp_dir().join(format!("hyperflux-mixed-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let log_path = tmp_dir.join("mixed.jsonl");
        let _ = std::fs::remove_file(&log_path);

        let sink = JsonlSink::open(&log_path).expect("JsonlSink::open");

        // Emit a HarvestEvent first.
        let mut harvest = HarvestEvent::new();
        harvest.harvest_id = 1;
        harvest.donor_vm_id = 2;
        sink.emit(100, &harvest).expect("emit harvest");

        // Emit a WorkloadMetric second.
        let metric = WorkloadMetric {
            target: String::from("q6"),
            query_id: 0,
            rtt_ns: 80_000,
            submit_tsc: 3_000_000,
            exec_start_tsc: 3_005_000,
            exec_end_tsc: 3_075_000,
            reply_tsc: 3_080_000,
        };
        sink.emit_metric(200, &metric).expect("emit_metric");
        sink.flush().expect("flush");
        drop(sink);

        let file = std::fs::File::open(&log_path).unwrap();
        let reader = BufReader::new(file);
        let lines: Vec<String> = reader.lines().map(|l| l.unwrap()).collect();
        assert_eq!(lines.len(), 2, "expected exactly 2 NDJSON lines");

        assert!(
            lines[0].contains("\"kind\":\"harvest_event\""),
            "line 0 should be harvest_event: {}",
            lines[0]
        );
        assert!(lines[0].contains("\"harvest_id\":1"));

        assert!(
            lines[1].contains("\"kind\":\"workload_metric\""),
            "line 1 should be workload_metric: {}",
            lines[1]
        );
        assert!(lines[1].contains("\"target\":\"q6\""));

        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_dir(&tmp_dir);
    }
}
