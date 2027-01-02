//! One thread opens and reads a file again and again and checks what it gets. Another one
//! computes, unless the argument `only-read` is there.
//!
//! To open and to read is a call to the host, so tests can take a core away during one, or
//! let the host wait.
//! Each thread reports about every 10 ms that it goes on.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec;
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::time::Instant;
use hyperflux_fluxos::{AttachedDirExt, hint, open_attached_dir, serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const REPORT_INTERVAL: Duration = Duration::from_millis(10);

fn compute() {
    let mut reported = Instant::now();
    loop {
        for _ in 0..1_000 {
            hint::spin_loop();
        }
        if reported.elapsed() >= REPORT_INTERVAL {
            serial_println!("host_call_probe: computed");
            reported = Instant::now();
        }
        yield_now();
    }
}

fn main() {
    let dir = open_attached_dir("files").expect("open the directory");
    let mut file = dir.open("/data").expect("open the file");
    let size = file.size() as usize;
    let mut expected = vec![0; size];
    assert_eq!(file.read(&mut expected), Ok(size));
    drop(file);

    if !runtime::args().any(|arg| arg == "only-read") {
        spawn(compute).expect("spawn the other thread");
    }
    let mut data = vec![0; size];
    let mut reported = Instant::now();
    loop {
        data.fill(0);
        let mut file = dir.open("/data").expect("open the file again");
        assert_eq!(file.read(&mut data), Ok(size));
        assert!(data == expected, "a read returned other data");
        if reported.elapsed() >= REPORT_INTERVAL {
            serial_println!("host_call_probe: read");
            reported = Instant::now();
        }
        yield_now();
    }
}
