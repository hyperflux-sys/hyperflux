#![no_std]
#![no_main]

//! Sends more than the client's window holds to a client that never reads, and
//! checks that sending and receiving fail once the connection is reset.

extern crate alloc;

use alloc::vec;
use hyperflux_common::NetError;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const PORT: u16 = 34010;
const ANSWER_LEN: usize = 1024 * 1024;

fn main() {
    let listener = TcpListener::bind(PORT, 1).expect("packet_reset_server bind");
    serial_println!("packet_reset_server: listening");
    let stream = listener.accept().expect("packet_reset_server accept");
    let answer = vec![0x5a; ANSWER_LEN];
    serial_println!("packet_reset_server: sending");
    assert_eq!(stream.send(&answer), Err(NetError::ConnectionReset));
    assert_eq!(stream.try_send(&answer), Err(NetError::ConnectionReset));
    assert_eq!(stream.recv(&mut [0]), Err(NetError::ConnectionReset));
    serial_println!("packet_reset_server: success");
}
