//! C code, which gets its library from `fluxos-std/c-library`.

use fluxos_c_library as _;

use std::ffi::c_int;
use std::sync::Barrier;
use std::thread;
use std::time::{Duration, Instant};

unsafe extern "C" {
    /// The line of the first check that failed, or 0.
    safe fn check_library() -> c_int;
    /// Whether the variables of a function kept their values while it ran.
    safe fn keeps_variables(rounds: u32) -> bool;

    // Of `threads.c`. All return the line of the first check that failed, or 0.
    safe fn check_locks() -> c_int;
    safe fn use_locks(rounds: c_int, give_up_vcpu: extern "C" fn()) -> c_int;
    safe fn delete_key() -> c_int;
    safe fn check_results(threads: c_int, rounds: c_int) -> c_int;
}

pub fn code() {
    assert_eq!(check_library(), 0, "line of code.c");
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| assert_eq!(check_library(), 0, "line of code.c"));
        }
    });

    // Interrupts come during this, at least when the host takes cores.
    let end = Instant::now() + Duration::from_millis(50);
    while Instant::now() < end {
        assert!(keeps_variables(10_000));
        thread::yield_now();
    }
}

pub fn locks() {
    const THREADS: c_int = 8;
    const ROUNDS: c_int = 500;

    extern "C" fn give_up_vcpu() {
        thread::yield_now();
    }

    assert_eq!(check_locks(), 0, "line of threads.c");
    let finished = Barrier::new(THREADS as usize + 1);
    let deleted = Barrier::new(THREADS as usize + 1);
    // Joins each thread, which waits for its destructors; the end of a scope does not.
    thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    assert_eq!(use_locks(ROUNDS, give_up_vcpu), 0, "line of threads.c");
                    finished.wait();
                    deleted.wait();
                })
            })
            .collect();
        finished.wait();
        assert_eq!(delete_key(), 0);
        deleted.wait();
        for thread in threads {
            thread.join().unwrap();
        }
    });
    assert_eq!(check_results(THREADS, ROUNDS), 0, "line of threads.c");
}
