//! C code, which gets its library from `fluxos-std/c-library`.

use fluxos_c_library as _;

use std::ffi::c_int;
use std::thread;
use std::time::{Duration, Instant};

unsafe extern "C" {
    /// The line of the first check that failed, or 0.
    safe fn check_library() -> c_int;
    /// Whether the variables of a function kept their values while it ran.
    safe fn keeps_variables(rounds: u32) -> bool;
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
