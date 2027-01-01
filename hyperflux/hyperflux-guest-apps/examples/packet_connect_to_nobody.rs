#![no_std]
#![no_main]

//! Connects to many addresses that nobody has while a thread computes on the only vCPU.
//!
//! The network stack asks for all these addresses again at the same time, which takes more
//! of the send queue than there is. Nobody answers, so free space in the queue is the only
//! sign that it can go on. It has to, or no connection attempt ever fails.

extern crate alloc;

use alloc::boxed::Box;
use core::hint::spin_loop;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_common::NetError;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

/// Each goes to its own address, because connections to one address share the requests.
const CONNECTIONS: usize = 256;

static FAILED: AtomicUsize = AtomicUsize::new(0);

fn main() {
    for index in 0..CONNECTIONS {
        let address = Ipv4Addr::new(10, 77, 1 + (index / 128) as u8, (index % 128) as u8);
        let nobody = SocketAddrV4::new(address, 1);
        spawn_closure(Box::new(move || {
            let error = TcpStream::connect(nobody).err();
            assert_eq!(error, Some(NetError::HostUnreachable));
            FAILED.fetch_add(1, Ordering::Release);
        }))
        .expect("packet_connect_to_nobody spawn");
    }
    while FAILED.load(Ordering::Acquire) < CONNECTIONS {
        spin_loop();
    }
    serial_println!("packet_connect_to_nobody: success");
}
