//! Ends in the way that its argument names.

use hyperflux_fluxos as _;

use std::process::ExitCode;
use std::thread;
use std::time::Duration;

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
