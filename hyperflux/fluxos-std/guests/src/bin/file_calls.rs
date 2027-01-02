//! Uses files in the way that the argument names. `hyperflux-vmm/tests/fluxos_std.rs` counts how
//! often that leaves the VM, and changes a file meanwhile.

use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_fluxos as _;

fn name(number: usize) -> String {
    format!("a file with number {number}")
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("whole-files") => {
            for number in 0..100 {
                let path = format!("/files/many/{}", name(number));
                assert_eq!(fs::read_to_string(path).unwrap(), name(number));
            }
        }
        Some("directories") => {
            for _ in 0..100 {
                assert_eq!(fs::read_dir("/files/deep").unwrap().count(), 1);
            }
        }
        Some("small-pieces") => {
            let mut file = BufReader::new(File::open("/files/big").unwrap());
            let mut size = 0;
            loop {
                let piece = file.fill_buf().unwrap().len();
                if piece == 0 {
                    break;
                }
                size += piece;
                file.consume(piece);
            }
            println!("read {size} bytes");
        }
        Some("closed-together") => drop(open_many()),
        Some("many-open-files") => {
            let files = open_many();
            // What came with them is too old by now, or there was no memory for it.
            thread::sleep(Duration::from_millis(5));
            for (number, mut file) in files.into_iter().enumerate() {
                let mut content = String::new();
                file.read_to_string(&mut content).unwrap();
                assert_eq!(content, name(number));
            }
        }
        Some("many-threads") => thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(read_big_file);
            }
        }),
        Some("follow") => follow(),
        other => panic!("unknown argument {other:?}"),
    }
}

fn open_many() -> Vec<File> {
    let open = |number| File::open(format!("/files/many/{}", name(number))).unwrap();
    (0..1000).map(open).collect()
}

/// Reads it in large pieces, and checks what is in them.
fn read_big_file() {
    let mut file = File::open("/files/big").unwrap();
    let mut piece = vec![0; 64 << 10];
    let mut position = 0;
    loop {
        let len = file.read(&mut piece).unwrap();
        if len == 0 {
            break;
        }
        for byte in &piece[..len] {
            assert_eq!(usize::from(*byte), position % 251, "at {position}");
            position += 1;
        }
    }
    assert_eq!(position as u64, file.metadata().unwrap().len());
}

/// Prints what the host adds to the file, until that ends with `end`.
fn follow() {
    let mut file = File::open("/files/growing").unwrap();
    let mut content = String::new();
    let started = Instant::now();
    while !content.ends_with("end") {
        assert!(started.elapsed() < Duration::from_secs(30), "{content}");
        if file.read_to_string(&mut content).unwrap() == 0 {
            thread::yield_now();
        } else {
            println!("content: {content}");
        }
        assert_eq!(
            content.len() as u64,
            file.metadata().unwrap().len().min(content.len() as u64)
        );
    }
}
