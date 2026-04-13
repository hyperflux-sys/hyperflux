#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::sync::{mpsc, oneshot};
use hyperflux_fluxos::{serial_println, spawn_closure, time};

hyperflux_fluxos::entry!(main);

fn main() {
    let (tx, rx) = mpsc::channel();
    assert!(rx.try_recv().is_none(), "try_recv should report an empty channel");

    let producer = spawn_closure(Box::new(move || {
        tx.send(1u32);
        tx.send(2u32);
        tx.send(3u32);
    }))
    .expect("producer should spawn");

    assert_eq!(rx.recv(), 1);
    assert_eq!(rx.recv(), 2);
    assert_eq!(rx.recv(), 3);
    producer.join();

    let (_tx_timeout, rx_timeout) = oneshot::channel::<u32>();
    assert!(rx_timeout.recv_timeout(Duration::from_millis(2)).is_err());

    let (tx_ok, rx_ok) = oneshot::channel();
    let sender = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(1));
        tx_ok.send(7u32);
    }))
    .expect("oneshot sender should spawn");
    assert_eq!(rx_ok.recv(), 7);
    sender.join();

    serial_println!("api_channels: success");
}
