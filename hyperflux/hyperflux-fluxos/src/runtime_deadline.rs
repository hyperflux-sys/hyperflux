use core::sync::atomic::{Ordering, compiler_fence};

use hyperflux_common::{
    RUNTIME_DEADLINE_ABI_VERSION, RUNTIME_DEADLINE_BASE, RUNTIME_DEADLINE_NONE,
    RUNTIME_DEADLINE_SOURCE_PACKET_TCP, RuntimeDeadlineBlock, RuntimeDeadlineSnapshot,
};

fn block() -> &'static RuntimeDeadlineBlock {
    let block = unsafe { &*(RUNTIME_DEADLINE_BASE as *const RuntimeDeadlineBlock) };
    assert_eq!(
        block.abi_version, RUNTIME_DEADLINE_ABI_VERSION,
        "runtime-deadline ABI version mismatch"
    );
    block
}

fn publish_deadline(source_mask: u64, deadline_guest_tsc: u64) {
    let block = block();
    loop {
        let raw_generation = block.raw_generation.load(Ordering::Acquire);
        if RuntimeDeadlineBlock::raw_generation_in_progress(raw_generation) {
            core::hint::spin_loop();
            continue;
        }

        let current_deadline = block.next_deadline_guest_tsc.load(Ordering::Relaxed);
        let current_source = block.source_mask.load(Ordering::Relaxed);
        if current_deadline == deadline_guest_tsc && current_source == source_mask {
            return;
        }

        match block.raw_generation.compare_exchange(
            raw_generation,
            raw_generation.wrapping_add(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                let armed_count = block.armed_count.load(Ordering::Relaxed).wrapping_add(1);
                let mut fired_count = block.fired_count.load(Ordering::Relaxed);
                if deadline_guest_tsc <= crate::metrics::read_tsc_serialized() {
                    fired_count = fired_count.wrapping_add(1);
                }

                compiler_fence(Ordering::Release);
                block
                    .next_deadline_guest_tsc
                    .store(deadline_guest_tsc, Ordering::Relaxed);
                block.source_mask.store(source_mask, Ordering::Relaxed);
                block.armed_count.store(armed_count, Ordering::Relaxed);
                block.fired_count.store(fired_count, Ordering::Relaxed);
                compiler_fence(Ordering::Release);
                block
                    .raw_generation
                    .store(raw_generation.wrapping_add(2), Ordering::Release);
                return;
            }
            Err(_) => core::hint::spin_loop(),
        }
    }
}

fn clear_deadline_source(source_mask: u64) {
    let block = block();
    loop {
        let raw_generation = block.raw_generation.load(Ordering::Acquire);
        if RuntimeDeadlineBlock::raw_generation_in_progress(raw_generation) {
            core::hint::spin_loop();
            continue;
        }

        let current_source = block.source_mask.load(Ordering::Relaxed);
        let new_source = current_source & !source_mask;
        if current_source == new_source {
            return;
        }

        match block.raw_generation.compare_exchange(
            raw_generation,
            raw_generation.wrapping_add(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                let cleared_count = block.cleared_count.load(Ordering::Relaxed).wrapping_add(1);
                let next_deadline = if new_source == 0 {
                    RUNTIME_DEADLINE_NONE
                } else {
                    block.next_deadline_guest_tsc.load(Ordering::Relaxed)
                };

                compiler_fence(Ordering::Release);
                block
                    .next_deadline_guest_tsc
                    .store(next_deadline, Ordering::Relaxed);
                block.source_mask.store(new_source, Ordering::Relaxed);
                block.cleared_count.store(cleared_count, Ordering::Relaxed);
                compiler_fence(Ordering::Release);
                block
                    .raw_generation
                    .store(raw_generation.wrapping_add(2), Ordering::Release);
                return;
            }
            Err(_) => core::hint::spin_loop(),
        }
    }
}

pub(crate) fn publish_packet_tcp_deadline(deadline_guest_tsc: u64) {
    publish_deadline(RUNTIME_DEADLINE_SOURCE_PACKET_TCP, deadline_guest_tsc);
}

pub(crate) fn packet_tcp_deadline_already_due() -> bool {
    let snapshot = snapshot();
    !snapshot.no_deadline()
        && (snapshot.source_mask & RUNTIME_DEADLINE_SOURCE_PACKET_TCP) != 0
        && snapshot.next_deadline_guest_tsc <= crate::metrics::read_tsc_serialized()
}

pub(crate) fn clear_packet_tcp_deadline() {
    clear_deadline_source(RUNTIME_DEADLINE_SOURCE_PACKET_TCP);
}

pub(crate) fn snapshot() -> RuntimeDeadlineSnapshot {
    block().stable_snapshot()
}

pub(crate) fn has_due_deadline() -> bool {
    let snapshot = snapshot();
    !snapshot.no_deadline()
        && snapshot.next_deadline_guest_tsc <= crate::metrics::read_tsc_serialized()
}
