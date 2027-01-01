//! Two threads that compute and never give way have to take turns.
//!
//! `THREADS` picks the case:
//! - `movable` (default): with one core, the host has to interrupt the running thread.
//! - `pinned`: each thread is pinned to a vCPU of its own. With one core, the host has to
//!   move it between the vCPUs.
//! - `sleeper`: the first thread sleeps for 1 ms again and again on a vCPU where the other
//!   one computes.
//! - `sleeper-apart`: the second thread sleeps like that on a vCPU of its own, which gives
//!   up its core meanwhile. With one core, the host has to take it from the other thread
//!   when the time is up.
//! - `sleeper-and-two`: a third thread sleeps on a vCPU where two compute. If its time is up
//!   when one of them is interrupted, it has to run before that one's next turn.
//! - `sleeper-and-two-deferred`: the same, but the two cannot be interrupted while they work,
//!   like a thread that allocates memory. They give way a moment later.
//!
//! Without `MILLISECONDS`, the probe ends once both have had several turns. With it, it
//! runs for that long and prints how much work they did, which shows what a turn costs.
//! `WORKING_SET_KB` is the memory that each thread goes through.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::vec;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::runtime::{preempt_disable, preempt_enable};
use hyperflux_fluxos::fluxos::{experimental, runtime};
use hyperflux_fluxos::time::{Instant, sleep, sleep_until};
use hyperflux_fluxos::{hint, serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

const TURNS_WANTED: u64 = 20;
/// A step of work takes well below 1 µs, so a longer pause means that the thread stood still.
const PAUSE: Duration = Duration::from_micros(10);
const SLEEP: Duration = Duration::from_millis(1);
const WORDS_PER_LINE: usize = 8;
const LINES_PER_STEP: usize = 16;

#[repr(align(128))]
struct Progress {
    steps: AtomicU64,
    turns: AtomicU64,
    longest_pause_ns: AtomicU64,
}

static PROGRESS: [Progress; 2] = [const {
    Progress {
        steps: AtomicU64::new(0),
        turns: AtomicU64::new(0),
        longest_pause_ns: AtomicU64::new(0),
    }
}; 2];
static STOP: AtomicBool = AtomicBool::new(false);
/// Both threads have had a core at the same time.
static BOTH_RUN: AtomicBool = AtomicBool::new(false);

/// When the time of the third thread is up, in ns since the start. 0 if it does not sleep.
static THIRD_SLEEPS_UNTIL_NS: AtomicU64 = AtomicU64::new(0);
/// How many more sleeps of the third thread have to end during a turn of another thread.
static SLEEPS_TO_CHECK: AtomicU64 = AtomicU64::new(0);
/// The computing threads cannot be interrupted while they work.
static DEFER_INTERRUPTS: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy)]
struct Limit {
    start: Instant,
    run_for: Option<Duration>,
}

impl Limit {
    fn reached(self, now: Instant) -> bool {
        match self.run_for {
            Some(duration) => now.duration_since(self.start) >= duration,
            None => {
                SLEEPS_TO_CHECK.load(Ordering::Relaxed) == 0
                    && PROGRESS
                        .iter()
                        .all(|progress| progress.turns.load(Ordering::Relaxed) >= TURNS_WANTED)
            }
        }
    }
}

fn env_number(name: &str) -> Option<u64> {
    runtime::env_var(name).map(|value| value.parse().expect("a number"))
}

fn compute(me: usize, limit: Limit) {
    let lines = env_number("WORKING_SET_KB").unwrap_or(4) as usize * 1024 / 64;
    let mut memory = vec![1u64; lines * WORDS_PER_LINE];
    let mut line = 0;
    let (mine, others) = (&PROGRESS[me], &PROGRESS[1 - me]);

    let mut last = Instant::now();
    let mut others_steps = others.steps.load(Ordering::Relaxed);
    // While both threads have a core, a pause is not a turn of the other one.
    let mut other_stood_still = true;
    let mut third_sleeps_until = THIRD_SLEEPS_UNTIL_NS.load(Ordering::Relaxed);
    let defer_interrupts = DEFER_INTERRUPTS.load(Ordering::Relaxed);
    while !STOP.load(Ordering::Relaxed) {
        if defer_interrupts {
            preempt_disable();
        }
        for _ in 0..LINES_PER_STEP {
            let word = &mut memory[line * WORDS_PER_LINE];
            *word = core::hint::black_box(word.wrapping_mul(31).wrapping_add(1));
            line = (line + 1) % lines;
        }
        mine.steps.fetch_add(1, Ordering::Relaxed);
        if defer_interrupts {
            // An interrupt that came meanwhile takes effect here.
            preempt_enable();
        }

        let now = Instant::now();
        let pause = now.duration_since(last);
        let turn_ended_ns = last.duration_since(limit.start).as_nanos() as u64;
        last = now;
        let sleeps_until = THIRD_SLEEPS_UNTIL_NS.load(Ordering::Relaxed);
        let steps = others.steps.load(Ordering::Relaxed);
        if pause >= PAUSE {
            if other_stood_still && steps != others_steps {
                mine.turns.fetch_add(1, Ordering::Relaxed);
                mine.longest_pause_ns
                    .fetch_max(pause.as_nanos() as u64, Ordering::Relaxed);
                // The sleep itself starts a little after its end was written down.
                let time_was_up = third_sleeps_until != 0
                    && turn_ended_ns > third_sleeps_until + PAUSE.as_nanos() as u64;
                if time_was_up {
                    assert_ne!(
                        sleeps_until, third_sleeps_until,
                        "an interrupted thread went before one whose sleep was over"
                    );
                    let left = SLEEPS_TO_CHECK.load(Ordering::Relaxed);
                    SLEEPS_TO_CHECK.store(left.saturating_sub(1), Ordering::Relaxed);
                }
            }
            other_stood_still = true;
        } else if steps != others_steps {
            other_stood_still = false;
            if !BOTH_RUN.swap(true, Ordering::Relaxed) {
                serial_println!("time_slice_probe: both threads run");
            }
        }
        others_steps = steps;
        third_sleeps_until = sleeps_until;
        if limit.reached(now) {
            STOP.store(true, Ordering::Relaxed);
        }
    }
}

/// Counts each time it wakes up as a turn of the threads in `turns_of`.
fn sleep_again_and_again(me: usize, turns_of: &[Progress], limit: Limit) {
    while !STOP.load(Ordering::Relaxed) {
        let start = Instant::now();
        sleep(SLEEP);
        let now = Instant::now();
        let late = now.duration_since(start).saturating_sub(SLEEP);
        PROGRESS[me].steps.fetch_add(1, Ordering::Relaxed);
        for progress in turns_of {
            progress.turns.fetch_add(1, Ordering::Relaxed);
        }
        PROGRESS[me]
            .longest_pause_ns
            .fetch_max(late.as_nanos() as u64, Ordering::Relaxed);
        if limit.reached(now) {
            STOP.store(true, Ordering::Relaxed);
        }
    }
}

fn main() {
    let limit = Limit {
        start: Instant::now(),
        run_for: env_number("MILLISECONDS").map(Duration::from_millis),
    };
    match runtime::env_var("THREADS").unwrap_or("movable") {
        "movable" => {
            let threads = [0, 1].map(|me| {
                spawn_closure(Box::new(move || compute(me, limit))).expect("spawn a thread")
            });
            for thread in threads {
                thread.join();
            }
        }
        "sleeper" => {
            // It can be too quick for the computing thread to notice the pause.
            let sleeper = spawn_pinned_closure(Box::new(move || {
                sleep_again_and_again(0, &PROGRESS, limit);
            }))
            .expect("spawn the sleeper");
            // On the sleeper's vCPU, and only once it sleeps.
            yield_now();
            let computer = spawn_pinned_closure(Box::new(move || compute(1, limit)))
                .expect("spawn the computing thread");
            sleeper.join();
            computer.join();
        }
        threads @ ("sleeper-and-two" | "sleeper-and-two-deferred") => {
            DEFER_INTERRUPTS.store(threads.ends_with("-deferred"), Ordering::Relaxed);
            SLEEPS_TO_CHECK.store(TURNS_WANTED, Ordering::Relaxed);
            let sleeper = spawn_closure(Box::new(move || {
                while !STOP.load(Ordering::Relaxed) {
                    // Not as long as a turn, so that most sleeps end in the middle of one.
                    let until = Instant::now()
                        .checked_add(SLEEP / 2)
                        .expect("a time that exists");
                    let until_ns = until.duration_since(limit.start).as_nanos() as u64;
                    THIRD_SLEEPS_UNTIL_NS.store(until_ns, Ordering::Relaxed);
                    sleep_until(until);
                    THIRD_SLEEPS_UNTIL_NS.store(0, Ordering::Relaxed);
                }
            }))
            .expect("spawn the sleeper");
            let threads = [0, 1].map(|me| {
                spawn_closure(Box::new(move || compute(me, limit))).expect("spawn a thread")
            });
            for thread in threads {
                thread.join();
            }
            sleeper.join();
        }
        "pinned" => pinned_to_two_vcpus(limit, move || compute(1, limit)),
        "sleeper-apart" => pinned_to_two_vcpus(limit, move || {
            sleep_again_and_again(1, &PROGRESS[1..], limit);
        }),
        other => panic!("unknown THREADS={other}"),
    }

    for (me, progress) in PROGRESS.iter().enumerate() {
        serial_println!(
            "time_slice_probe: thread={} steps={} turns={} longest_pause_ns={}",
            me,
            progress.steps.load(Ordering::Relaxed),
            progress.turns.load(Ordering::Relaxed),
            progress.longest_pause_ns.load(Ordering::Relaxed),
        );
    }
    serial_println!("time_slice_probe: ok");
}

/// Computes on one vCPU and runs `second` on another one.
fn pinned_to_two_vcpus(limit: Limit, second: impl FnOnce() + 'static) {
    static SECOND_STARTED: AtomicBool = AtomicBool::new(false);

    let first_vcpu = experimental::current_vcpu_id();
    let first = spawn_pinned_closure(Box::new(move || {
        while !SECOND_STARTED.load(Ordering::Acquire) {
            hint::spin_loop();
        }
        compute(0, limit);
    }))
    .expect("spawn a pinned thread");
    let starter = spawn_closure(Box::new(move || {
        // A thread is pinned to the vCPU that spawns it.
        while experimental::current_vcpu_id() == first_vcpu {
            yield_now();
        }
        spawn_pinned_closure(Box::new(move || {
            SECOND_STARTED.store(true, Ordering::Release);
            second();
        }))
        .expect("spawn a pinned thread")
        .join();
    }))
    .expect("spawn a thread");
    first.join();
    starter.join();
}
