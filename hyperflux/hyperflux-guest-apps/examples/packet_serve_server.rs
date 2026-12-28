#![no_std]
#![no_main]

//! Echoes bytes with `TcpListener::serve`, on one port with a low limit on open
//! connections and on one where only the VM's memory limits them.

extern crate alloc;

use alloc::boxed::Box;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LIMITED_PORT: u16 = 34008;
const UNLIMITED_PORT: u16 = 34009;
const MAX_OPEN: usize = 4;

fn main() {
    let limited = TcpListener::bind(LIMITED_PORT, 128).expect("packet_serve_server bind");
    let unlimited = TcpListener::bind(UNLIMITED_PORT, 128).expect("packet_serve_server bind");
    spawn_closure(Box::new(move || {
        let error = limited.serve(MAX_OPEN, echo);
        panic!("packet_serve_server: serve returned {:?}", error);
    }))
    .expect("packet_serve_server spawn");
    serial_println!("packet_serve_server: listening");
    let error = unlimited.serve(usize::MAX, echo);
    panic!("packet_serve_server: serve returned {:?}", error);
}

fn echo(stream: TcpStream) {
    let mut buf = [0u8; 1];
    while stream.recv(&mut buf) == Ok(1) {
        if stream.send(&buf) != Ok(1) {
            return;
        }
    }
}
