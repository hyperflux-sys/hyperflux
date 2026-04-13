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
    assert!(
        matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "try_recv should report an empty channel"
    );

    let producer = spawn_closure(Box::new(move || {
        tx.send(1u32).expect("send #1 should succeed");
        tx.send(2u32).expect("send #2 should succeed");
        tx.send(3u32).expect("send #3 should succeed");
    }))
    .expect("producer should spawn");

    assert_eq!(rx.recv().expect("recv #1 should succeed"), 1);
    assert_eq!(rx.recv().expect("recv #2 should succeed"), 2);
    assert_eq!(rx.recv().expect("recv #3 should succeed"), 3);
    producer.join();

    let (bounded_tx, bounded_rx) = mpsc::bounded(1);
    bounded_tx.send(11u32).expect("bounded send should succeed");
    match bounded_tx.try_send(12u32) {
        Err(mpsc::TrySendError::Full(12)) => {}
        _ => panic!("bounded try_send should report Full for the unsent value"),
    }
    assert_eq!(
        bounded_rx.recv_timeout(Duration::from_millis(2)),
        Ok(11u32),
        "bounded recv_timeout should drain the queued item"
    );
    bounded_tx
        .send_timeout(13u32, Duration::from_millis(2))
        .expect("bounded send_timeout should succeed once space is available");
    assert_eq!(
        bounded_rx.recv().expect("bounded recv should succeed"),
        13u32
    );

    let (drain_tx, drain_rx) = mpsc::channel();
    drain_tx.send(21u32).expect("drain send should succeed");
    drop(drain_tx);
    assert_eq!(drain_rx.recv().expect("drain recv should succeed"), 21u32);
    assert_eq!(drain_rx.recv(), Err(mpsc::RecvError::Closed));

    let (close_tx, close_rx) = mpsc::bounded::<u32>(1);
    close_rx.close();
    assert!(
        close_tx.is_closed(),
        "receiver close should be visible to sender"
    );
    match close_tx.send(99u32) {
        Err(mpsc::SendError::Closed(99)) => {}
        _ => panic!("send should return the unsent value when the receiver is closed"),
    }
    match close_tx.try_send(100u32) {
        Err(mpsc::TrySendError::Closed(100)) => {}
        _ => panic!("try_send should return Closed for the unsent value"),
    }
    match close_tx.send_timeout(101u32, Duration::from_millis(2)) {
        Err(mpsc::SendTimeoutError::Closed(101)) => {}
        _ => panic!("send_timeout should return Closed for the unsent value"),
    }

    let (timeout_closed_tx, timeout_closed_rx) = mpsc::channel::<u32>();
    drop(timeout_closed_tx);
    assert_eq!(
        timeout_closed_rx.recv_timeout(Duration::from_millis(2)),
        Err(mpsc::RecvTimeoutError::Closed)
    );

    let (_tx_timeout, mut rx_timeout) = oneshot::channel::<u32>();
    assert_eq!(
        rx_timeout.recv_timeout(Duration::from_millis(2)),
        Err(oneshot::RecvTimeoutError::Timeout)
    );

    let (tx_closed, mut rx_closed) = oneshot::channel::<u32>();
    drop(tx_closed);
    assert_eq!(rx_closed.recv(), Err(oneshot::RecvError::Closed));

    let (tx_ok, mut rx_ok) = oneshot::channel();
    let sender = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(1));
        tx_ok.send(7u32).expect("oneshot send should succeed");
    }))
    .expect("oneshot sender should spawn");
    assert_eq!(
        rx_ok.recv_timeout(Duration::from_millis(10)),
        Ok(7u32),
        "oneshot recv_timeout should allow a later retry-free success path"
    );
    sender.join();

    let (tx_retry, mut rx_retry) = oneshot::channel();
    let retry_sender = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(4));
        tx_retry.send(9u32).expect("retry send should succeed");
    }))
    .expect("retry sender should spawn");
    assert_eq!(
        rx_retry.recv_timeout(Duration::from_millis(1)),
        Err(oneshot::RecvTimeoutError::Timeout)
    );
    assert_eq!(
        rx_retry.recv_timeout(Duration::from_millis(20)),
        Ok(9u32),
        "same receiver should remain usable after a timeout"
    );
    retry_sender.join();

    let (tx_gone, rx_gone) = oneshot::channel::<u32>();
    drop(rx_gone);
    assert_eq!(tx_gone.send(17u32), Err(17u32));

    let (tx_closed_timeout, mut rx_closed_timeout) = oneshot::channel::<u32>();
    drop(tx_closed_timeout);
    assert_eq!(
        rx_closed_timeout.recv_timeout(Duration::from_millis(2)),
        Err(oneshot::RecvTimeoutError::Closed)
    );

    serial_println!("api_channels: success");
}
