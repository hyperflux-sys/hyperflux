#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::hint::spin_loop;
use core::sync::atomic::{AtomicBool, Ordering};
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const SERVER_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(10, 77, 0, 34), 34011);
const CONNECTIONS: usize = 6;
const THREADS: usize = 3;
const BYTES_PER_THREAD: usize = 256 * 1024;

static GOT_ALL_ANSWERS: AtomicBool = AtomicBool::new(false);

fn write(stream: &TcpStream, byte: u8) {
    let data = [byte; 4096];
    let mut left = BYTES_PER_THREAD;
    while left > 0 {
        let len = left.min(data.len());
        let written = stream.send(&data[..len]);
        assert_eq!(written, Ok(len));
        left -= len;
    }
}

fn main() {
    let mut writers = Vec::new();
    let mut streams = Vec::new();
    for _ in 0..CONNECTIONS {
        let stream =
            Arc::new(TcpStream::connect(SERVER_ADDR).expect("packet_shared_stream_client connect"));
        streams.push(stream);
    }
    for stream in &streams {
        for thread in 0..THREADS {
            let stream = Arc::clone(stream);
            writers.push(
                spawn_closure(Box::new(move || write(&stream, thread as u8 + 1)))
                    .expect("packet_shared_stream_client spawn"),
            );
        }
    }
    let computing = (runtime::env_var("HF_COMPUTE") == Some("1")).then(|| {
        spawn_closure(Box::new(|| {
            while !GOT_ALL_ANSWERS.load(Ordering::Acquire) {
                spin_loop();
            }
        }))
        .expect("packet_shared_stream_client spawn")
    });
    for writer in writers {
        writer.join();
    }
    for stream in streams {
        let mut done = [0u8; 1];
        assert_eq!(stream.recv(&mut done), Ok(1));
        assert_eq!(&done, b"D");
    }
    GOT_ALL_ANSWERS.store(true, Ordering::Release);
    if let Some(computing) = computing {
        computing.join();
    }
    serial_println!("packet_shared_stream_client: success");
}
