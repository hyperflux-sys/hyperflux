#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::sync::{CancellationToken, mpsc, oneshot};
use hyperflux_fluxos::{serial_println, spawn_closure, time};

hyperflux_fluxos::entry!(main);

/// Runs `act` once the caller waits. Returns a token that is cancelled long
/// after that, so that a wait which `act` did not wake still ends. What `act`
/// returns stays alive until then.
fn act_later<T>(act: impl FnOnce() -> T + 'static) -> CancellationToken {
    let token = CancellationToken::new();
    let late_cancel = token.clone();
    spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(2));
        let _kept = act();
        time::sleep(Duration::from_millis(500));
        late_cancel.cancel();
    }))
    .expect("helper should spawn")
    .detach();
    token
}

/// The other end of a channel has to wake a wait that can be cancelled.
///
/// Prints what failed instead of panicking: a panic halts the guest, and the
/// host test would wait for it forever.
fn cancelable_waits() -> bool {
    let mut passed = true;
    let mut check = |ok: bool, failure: &str| {
        if !ok {
            serial_println!("api_channels: {}", failure);
            passed = false;
        }
    };

    // The sender is gone by the time the receiver looks, but its value is not.
    let (tx, rx) = mpsc::channel();
    let token = act_later(move || tx.send(1u32).is_ok());
    let received = rx.recv_cancelable(&token);
    check(
        !token.is_cancelled(),
        "a send did not wake mpsc recv_cancelable",
    );
    check(
        received == Ok(1),
        "mpsc recv_cancelable lost a value whose sender is gone",
    );

    let (tx, rx) = mpsc::channel::<u32>();
    let token = act_later(move || drop(tx));
    let received = rx.recv_cancelable(&token);
    check(
        !token.is_cancelled() && received == Err(mpsc::RecvCancelableError::Closed),
        "the last sender did not wake mpsc recv_cancelable",
    );

    let (tx, rx) = mpsc::bounded(1);
    check(tx.send(1u32).is_ok(), "a send to an empty channel failed");
    let token = act_later(move || {
        let _ = rx.recv();
        rx
    });
    let sent = tx.send_cancelable(2, &token);
    check(
        !token.is_cancelled() && sent.is_ok(),
        "a receive did not wake send_cancelable",
    );

    let (tx, rx) = mpsc::bounded(1);
    check(tx.send(1u32).is_ok(), "a send to an empty channel failed");
    let token = act_later(move || {
        rx.close();
        rx
    });
    let sent = tx.send_cancelable(2, &token);
    check(
        !token.is_cancelled() && matches!(sent, Err(mpsc::SendCancelableError::Closed(2))),
        "a close did not wake send_cancelable",
    );

    let (tx, mut rx) = oneshot::channel();
    let token = act_later(move || tx.send(1u32).is_ok());
    let received = rx.recv_cancelable(&token);
    check(
        !token.is_cancelled() && received == Ok(1),
        "a send did not wake oneshot recv_cancelable",
    );

    // Cancelling still works when nothing else happens.
    let (_tx, mut rx) = oneshot::channel::<u32>();
    let token = CancellationToken::new();
    let cancel = token.clone();
    act_later(move || cancel.cancel());
    check(
        rx.recv_cancelable(&token) == Err(oneshot::RecvCancelableError::Cancelled),
        "cancelling did not end oneshot recv_cancelable",
    );

    passed
}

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

    if cancelable_waits() {
        serial_println!("api_channels: success");
    }
}
