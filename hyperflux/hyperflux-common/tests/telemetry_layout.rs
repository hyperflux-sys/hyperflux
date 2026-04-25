//! Layout pins for the [`HarvestEvent`] donor-harm telemetry record.
//!
//! These tests pin the record shape that every consumer relies on:
//! every harvest event must be emitted with a record whose field offsets,
//! total size, alignment, and `schema_version` match what downstream
//! telemetry consumers expect. Any accidental edit to [`HarvestEvent`] that
//! changes its shape must either update these pins (and bump
//! [`TELEMETRY_SCHEMA_VERSION`]) or fail loudly here.

use core::mem::{align_of, offset_of, size_of};

use hyperflux_common::telemetry::{
    HARVEST_RECOVERY_PENDING, HARVEST_THROUGHPUT_SAMPLE_COUNT, HarvestEvent, HarvestMechanism,
    TELEMETRY_SCHEMA_VERSION,
};

#[test]
fn schema_version_is_pinned() {
    // v2 added `HarvestEvent::mechanism: u8` at offset 89.
    assert_eq!(TELEMETRY_SCHEMA_VERSION, 2);
}

#[test]
fn throughput_sample_count_is_pinned() {
    // 8 samples at 125 µs cadence covers the 1 ms harvest window.
    // Changing this value is a schema change and requires a version bump.
    assert_eq!(HARVEST_THROUGHPUT_SAMPLE_COUNT, 8);
}

#[test]
fn harvest_event_size_is_two_cache_lines() {
    assert_eq!(size_of::<HarvestEvent>(), 128);
    assert_eq!(size_of::<HarvestEvent>(), HarvestEvent::BYTE_LEN);
}

#[test]
fn harvest_event_is_cache_line_aligned() {
    assert_eq!(align_of::<HarvestEvent>(), 64);
}

#[test]
fn harvest_event_field_offsets_are_pinned() {
    // u64 fields, 8-byte aligned, laid out first for natural alignment.
    assert_eq!(offset_of!(HarvestEvent, harvest_id), 0);
    assert_eq!(offset_of!(HarvestEvent, harvest_start_tsc), 8);
    assert_eq!(offset_of!(HarvestEvent, harvest_end_tsc), 16);
    assert_eq!(offset_of!(HarvestEvent, recovery_point_tsc), 24);

    // u32 scalar fields packed into the remainder of the first cache line
    // and the start of the second.
    assert_eq!(offset_of!(HarvestEvent, donor_vm_id), 32);
    assert_eq!(offset_of!(HarvestEvent, recipient_vm_id), 36);
    assert_eq!(offset_of!(HarvestEvent, donor_throughput_pre), 40);
    assert_eq!(offset_of!(HarvestEvent, donor_throughput_post), 44);
    assert_eq!(offset_of!(HarvestEvent, stall_count), 48);
    assert_eq!(offset_of!(HarvestEvent, schema_version), 52);

    // [u32; 8] sample array (32 bytes).
    assert_eq!(offset_of!(HarvestEvent, donor_throughput_during), 56);

    // u8 tail fields + reserved padding that pads the struct to 128 B.
    // Schema v2 inserts `mechanism: u8` between
    // `cores_transferred` and `reserved`; total / alignment unchanged.
    assert_eq!(offset_of!(HarvestEvent, cores_transferred), 88);
    assert_eq!(offset_of!(HarvestEvent, mechanism), 89);
    assert_eq!(offset_of!(HarvestEvent, reserved), 90);
}

#[test]
fn harvest_event_default_sets_schema_version() {
    let event = HarvestEvent::new();
    assert_eq!(event.schema_version, TELEMETRY_SCHEMA_VERSION);
    assert_eq!(event.recovery_point_tsc, HARVEST_RECOVERY_PENDING);
    assert_eq!(event.harvest_id, 0);
    assert_eq!(event.donor_vm_id, 0);
    assert_eq!(event.recipient_vm_id, 0);
    assert_eq!(event.cores_transferred, 0);
    assert_eq!(event.harvest_start_tsc, 0);
    assert_eq!(event.harvest_end_tsc, 0);
    assert_eq!(event.donor_throughput_pre, 0);
    assert_eq!(event.donor_throughput_post, 0);
    assert_eq!(event.stall_count, 0);
    assert_eq!(
        event.donor_throughput_during,
        [0u32; HARVEST_THROUGHPUT_SAMPLE_COUNT],
    );
    // Schema v2: `mechanism` defaults to `Preemption` (1) per the production
    // policy decision; `reserved` shrunk to 38 bytes to absorb the new field
    // without changing total size / alignment.
    assert_eq!(event.mechanism, HarvestMechanism::Preemption as u8);
    assert_eq!(event.reserved, [0u8; 38]);
}

#[test]
fn harvest_event_default_equals_new() {
    assert_eq!(HarvestEvent::default(), HarvestEvent::new());
}

#[test]
fn harvest_recovery_pending_sentinel_is_u64_max() {
    // The sentinel must never collide with a real TSC reading; u64::MAX is
    // the conventional choice in this crate.
    assert_eq!(HARVEST_RECOVERY_PENDING, u64::MAX);
}
