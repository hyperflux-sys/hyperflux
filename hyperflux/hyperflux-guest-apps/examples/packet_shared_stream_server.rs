#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34011;
const CONNECTIONS: usize = 6;
const THREADS: usize = 3;
const BYTES_PER_THREAD: usize = 256 * 1024;
const TOTAL: usize = THREADS * BYTES_PER_THREAD;

struct Received {
    stream: TcpStream,
    bytes: AtomicUsize,
    sum: AtomicU64,
}

/// The reader of the last byte answers. The others wait until the client closes.
fn read(received: &Received) {
    let mut buf = [0u8; 700];
    loop {
        let n = received
            .stream
            .recv(&mut buf)
            .expect("packet_shared_stream_server recv");
        if n == 0 {
            return;
        }
        let sum = buf[..n].iter().map(|&byte| byte as u64).sum();
        received.sum.fetch_add(sum, Ordering::AcqRel);
        if received.bytes.fetch_add(n, Ordering::AcqRel) + n == TOTAL {
            let written = received.stream.send(b"D");
            assert_eq!(written, Ok(1));
        }
    }
}

fn main() {
    let listener =
        TcpListener::bind(PORT, CONNECTIONS as u32).expect("packet_shared_stream_server bind");
    serial_println!("packet_shared_stream_server: listening");

    let mut connections = Vec::new();
    let mut readers = Vec::new();
    for _ in 0..CONNECTIONS {
        let received = Arc::new(Received {
            stream: listener
                .accept()
                .expect("packet_shared_stream_server accept"),
            bytes: AtomicUsize::new(0),
            sum: AtomicU64::new(0),
        });
        for _ in 0..THREADS {
            let received = Arc::clone(&received);
            readers.push(
                spawn_closure(Box::new(move || read(&received)))
                    .expect("packet_shared_stream_server spawn"),
            );
        }
        connections.push(received);
    }
    for reader in readers {
        reader.join();
    }
    // Sender n sends only the byte n + 1.
    let expected: usize = (1..=THREADS).map(|byte| byte * BYTES_PER_THREAD).sum();
    for received in connections {
        assert_eq!(received.bytes.load(Ordering::Acquire), TOTAL);
        assert_eq!(received.sum.load(Ordering::Acquire), expected as u64);
    }
    serial_println!("packet_shared_stream_server: success");
}
