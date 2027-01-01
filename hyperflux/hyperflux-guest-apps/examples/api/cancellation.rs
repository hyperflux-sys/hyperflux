#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::sync::{CancellationToken, Cancelled, mpsc};
use hyperflux_fluxos::time::{self, Instant};
use hyperflux_fluxos::{
    current, park_cancelable, park_timeout_cancelable, serial_println, spawn, spawn_closure,
};

hyperflux_fluxos::entry!(main);

static DETACHED_DONE: AtomicBool = AtomicBool::new(false);

fn detach_worker() {
    time::sleep(Duration::from_millis(2));
    DETACHED_DONE.store(true, Ordering::Release);
}

fn long_join_worker() {
    time::sleep(Duration::from_millis(20));
}

fn main() {
    let sleep_token = CancellationToken::new();
    let sleep_token_canceller = sleep_token.clone();
    let sleep_canceller = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(2));
        assert!(
            sleep_token_canceller.cancel(),
            "first cancellation should report true"
        );
        assert!(
            !sleep_token_canceller.cancel(),
            "repeated cancellation should stay idempotent"
        );
    }))
    .expect("sleep canceller should spawn");
    assert_eq!(
        time::sleep_cancelable(Duration::from_millis(50), &sleep_token),
        Err(hyperflux_fluxos::sync::Cancelled),
        "sleep_cancelable should wake on token cancellation"
    );
    sleep_canceller.join();

    // An unpark is no cancellation.
    current().unpark_handle().unpark();
    let sleep_start = Instant::now();
    assert_eq!(
        time::sleep_cancelable(Duration::from_millis(3), &CancellationToken::new()),
        Ok(())
    );
    assert!(sleep_start.elapsed() >= Duration::from_millis(3));

    // That unpark is for the next park. A cancelled one leaves it there.
    assert_eq!(park_cancelable(&sleep_token), Err(Cancelled));
    let token = CancellationToken::new();
    let first_park = park_timeout_cancelable(Duration::from_secs(1), &token);
    assert!(!first_park.expect("nobody cancels this").timed_out());
    let second_park = park_timeout_cancelable(Duration::from_millis(1), &token);
    assert!(second_park.expect("nobody cancels this").timed_out());

    let join_handle = spawn(long_join_worker).expect("join worker should spawn");
    assert_eq!(
        join_handle.try_join(),
        Err(hyperflux_fluxos::thread::TryJoinError::Pending)
    );
    assert_eq!(
        join_handle.join_timeout(Duration::from_millis(1)),
        Err(hyperflux_fluxos::thread::JoinTimeoutError::TimedOut)
    );

    let join_token = CancellationToken::new();
    let join_token_canceller = join_token.clone();
    let join_canceller = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(2));
        join_token_canceller.cancel();
    }))
    .expect("join canceller should spawn");
    assert_eq!(
        join_handle.join_cancelable(&join_token),
        Err(hyperflux_fluxos::sync::Cancelled)
    );
    join_canceller.join();
    join_handle.join();

    let detached = spawn(detach_worker).expect("detach worker should spawn");
    detached.detach();
    time::sleep(Duration::from_millis(10));
    assert!(
        DETACHED_DONE.load(Ordering::Acquire),
        "detached work should complete without a join handle"
    );

    let (tx, rx) = mpsc::bounded::<u32>(1);
    let recv_token = CancellationToken::new();
    let recv_token_canceller = recv_token.clone();
    let recv_canceller = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(2));
        recv_token_canceller.cancel();
    }))
    .expect("recv canceller should spawn");
    assert_eq!(
        rx.recv_cancelable(&recv_token),
        Err(mpsc::RecvCancelableError::Cancelled)
    );
    recv_canceller.join();

    tx.send(7)
        .expect("send after cancellation should still work");
    assert_eq!(
        rx.recv().expect("recv after cancellation should succeed"),
        7
    );

    let send_token = CancellationToken::new();
    let send_token_canceller = send_token.clone();
    tx.send(8).expect("queue fill should succeed");
    let send_canceller = spawn_closure(Box::new(move || {
        time::sleep(Duration::from_millis(2));
        send_token_canceller.cancel();
    }))
    .expect("send canceller should spawn");
    match tx.send_cancelable(9, &send_token) {
        Err(mpsc::SendCancelableError::Cancelled(9)) => {}
        _ => panic!("send_cancelable should return the unsent value on cancellation"),
    }
    send_canceller.join();
    assert_eq!(rx.recv().expect("drain queued send"), 8);

    let shutdown = runtime::shutdown_token();
    let shutdown_trigger = spawn_closure(Box::new(|| {
        time::sleep(Duration::from_millis(2));
        runtime::signal_shutdown();
    }))
    .expect("shutdown trigger should spawn");
    assert_eq!(
        time::sleep_cancelable(Duration::from_millis(50), &shutdown),
        Err(hyperflux_fluxos::sync::Cancelled),
        "shutdown token should wake cancellation-aware waits"
    );
    shutdown_trigger.join();
    assert!(
        shutdown.is_cancelled(),
        "shutdown token should remain cancelled"
    );

    serial_println!("api_cancellation: success");
}
