use core::sync::atomic::{Ordering, compiler_fence};

use hyperflux_common::{
    PACKET_TIMER_DEADLINE_ABI_VERSION, PACKET_TIMER_DEADLINE_BASE, PACKET_TIMER_DEADLINE_NONE,
    PacketTimerDeadline, PacketTimerDeadlineSnapshot,
};

use crate::sched::SchedulerPreemptGuard;

fn block() -> &'static PacketTimerDeadline {
    let block = unsafe { &*(PACKET_TIMER_DEADLINE_BASE as *const PacketTimerDeadline) };
    assert_eq!(
        block.abi_version, PACKET_TIMER_DEADLINE_ABI_VERSION,
        "packet-timer-deadline ABI version mismatch"
    );
    block
}

/// Keeps the thread from being interrupted while it writes.
///
/// Everyone waits while the generation says that a write is in progress, also the scheduler.
/// If it waited for a thread that was interrupted in the middle, that thread would never go
/// on.
fn guard_write() -> SchedulerPreemptGuard {
    SchedulerPreemptGuard::new()
}

pub(crate) fn publish(deadline_guest_tsc: u64) {
    let block = block();
    loop {
        let raw_generation = block.raw_generation.load(Ordering::Acquire);
        if PacketTimerDeadline::raw_generation_in_progress(raw_generation) {
            core::hint::spin_loop();
            continue;
        }

        if block.next_deadline_guest_tsc.load(Ordering::Relaxed) == deadline_guest_tsc {
            return;
        }

        let _guard = guard_write();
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

pub(crate) fn clear() {
    let block = block();
    loop {
        let raw_generation = block.raw_generation.load(Ordering::Acquire);
        if PacketTimerDeadline::raw_generation_in_progress(raw_generation) {
            core::hint::spin_loop();
            continue;
        }

        if block.next_deadline_guest_tsc.load(Ordering::Relaxed) == PACKET_TIMER_DEADLINE_NONE {
            return;
        }

        let _guard = guard_write();
        match block.raw_generation.compare_exchange(
            raw_generation,
            raw_generation.wrapping_add(1),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                let cleared_count = block.cleared_count.load(Ordering::Relaxed).wrapping_add(1);

                compiler_fence(Ordering::Release);
                block
                    .next_deadline_guest_tsc
                    .store(PACKET_TIMER_DEADLINE_NONE, Ordering::Relaxed);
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

pub(crate) fn snapshot() -> PacketTimerDeadlineSnapshot {
    block().stable_snapshot()
}

pub(crate) fn has_due_deadline() -> bool {
    let snapshot = snapshot();
    !snapshot.no_deadline()
        && snapshot.next_deadline_guest_tsc <= crate::metrics::read_tsc_serialized()
}
