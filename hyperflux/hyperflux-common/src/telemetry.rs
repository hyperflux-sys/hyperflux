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
pub const TELEMETRY_SCHEMA_VERSION: u32 = 1;

/// Sentinel value used in [`HarvestEvent::recovery_point_tsc`] when donor
/// throughput has not yet recovered to the recovery threshold at the time the
/// event is emitted.
pub const HARVEST_RECOVERY_PENDING: u64 = u64::MAX;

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
/// - Offset  89: `reserved`                ([u8; 39])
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
    /// Reserved padding; keeps the struct at 128 bytes and reserves extension
    /// budget for future fields without a schema bump-for-padding.
    pub reserved: [u8; 39],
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
            reserved: [0u8; 39],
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
const _: () = assert!(TELEMETRY_SCHEMA_VERSION == 1);
