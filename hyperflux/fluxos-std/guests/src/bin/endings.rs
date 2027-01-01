//! Ends in the way that its argument names.

use hyperflux_fluxos as _;

use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

/// Functions that run when the program ends, unless it crashes. The last one is first.
#[used]
#[unsafe(link_section = ".fini_array")]
static AT_THE_END: [extern "C" fn(); 2] = [say_goodbye, end_again];

/// Whether `end_again` ends the program once more.
static END_AGAIN: AtomicBool = AtomicBool::new(false);

extern "C" fn end_again() {
    // Another thread can want to end the program now, but must not cut this short.
    thread::spawn(|| std::process::exit(7));
    thread::sleep(Duration::from_millis(5));
    println!("the last function ran");
    if END_AGAIN.load(Ordering::Relaxed) {
        std::process::exit(6);
    }
}

extern "C" fn say_goodbye() {
    println!("the first function ran");
}

fn main() -> ExitCode {
    let ending = std::env::args().nth(1).expect("the way to end");
    println!("ending: {ending}");
    match ending.as_str() {
        "return" => ExitCode::SUCCESS,
        "return-status" => ExitCode::from(3),
        "exit" => std::process::exit(0),
        "exit-status" => std::process::exit(4),
        "exit-in-thread" => {
            thread::spawn(|| std::process::exit(5)).join().unwrap();
            unreachable!()
        }
        "exit-again" => {
            END_AGAIN.store(true, Ordering::Relaxed);
            ExitCode::SUCCESS
        }
        "panic" => panic!("on purpose"),
        "panic-in-thread" => {
            let _ = thread::Builder::new()
                .name("worker".into())
                .spawn(|| panic!("in a thread, on purpose"))
                .unwrap()
                .join();
            unreachable!()
        }
        "abort" => std::process::abort(),
        "stack-overflow" => {
            println!("{}", overflow(u64::MAX));
            ExitCode::SUCCESS
        }
        "out-of-memory" => {
            let mut blocks = Vec::new();
            loop {
                blocks.push(std::hint::black_box(vec![1_u8; 1 << 20]));
            }
        }
        "leave-threads" => {
            // The program ends with `main`, whatever its threads do.
            thread::spawn(|| {
                loop {
                    thread::sleep(Duration::from_millis(1));
                }
            });
            ExitCode::SUCCESS
        }
        other => panic!("unknown way to end: {other}"),
    }
}

fn overflow(depth: u64) -> u64 {
    let block = std::hint::black_box([depth; 64]);
    if depth == 0 {
        return 0;
    }
    overflow(depth - 1) + block[7]
}
