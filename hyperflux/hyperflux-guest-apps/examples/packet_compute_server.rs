#![no_std]
#![no_main]

//! Computes without a pause while the network needs its only vCPU.
//!
//! At first, a second thread answers requests meanwhile. Then the computing thread is the
//! only one, so the network stack has to accept a connection that no thread waits for.
//!
//! With `COUNT_TURNS=1`, a third thread counts the turns of the computing one. A request
//! that arrives during such a turn has to be answered before the next one.

extern crate alloc;

use alloc::boxed::Box;
use core::hint::spin_loop;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::time::Instant;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const REQUEST_PORT: u16 = 34016;
const UNATTENDED_PORT: u16 = 34017;
/// Much longer than a client needs to connect.
const COMPUTE_ALONE: Duration = Duration::from_secs(5);

static ANSWERED_ALL: AtomicBool = AtomicBool::new(false);
/// How many turns of the computing thread are over.
static TURNS: AtomicU32 = AtomicU32::new(0);

fn main() {
    let count_turns = runtime::env_var("COUNT_TURNS") == Some("1");
    let requests = TcpListener::bind(REQUEST_PORT, 1).expect("packet_compute_server bind");
    let _unattended = TcpListener::bind(UNATTENDED_PORT, 1).expect("packet_compute_server bind");
    spawn_closure(Box::new(move || {
        let stream = requests.accept().expect("packet_compute_server accept");
        let (answers, after_one_turn) = answer_requests(&stream);
        if count_turns {
            serial_println!(
                "packet_compute_server: {after_one_turn} of {answers} answers after one turn"
            );
            // A request can come late, and then it takes another turn.
            assert!(
                after_one_turn > answers / 2,
                "the computing thread went before the one that had received a request"
            );
            serial_println!("packet_compute_server: answered in order");
        }
        ANSWERED_ALL.store(true, Ordering::Release);
    }))
    .expect("packet_compute_server spawn");
    if count_turns {
        // It is always ready, so it runs once after each turn of the computing thread.
        spawn_closure(Box::new(|| {
            while !ANSWERED_ALL.load(Ordering::Acquire) {
                TURNS.fetch_add(1, Ordering::Relaxed);
                yield_now();
            }
        }))
        .expect("packet_compute_server spawn");
    }
    serial_println!("packet_compute_server: listening");
    while !ANSWERED_ALL.load(Ordering::Acquire) {
        spin_loop();
    }

    let start = Instant::now();
    while start.elapsed() < COMPUTE_ALONE {
        spin_loop();
    }
    serial_println!("packet_compute_server: computed");
}

/// Returns the number of answers and how many of them the computing thread held up for at
/// most one turn.
fn answer_requests(stream: &TcpStream) -> (u32, u32) {
    let mut buf = [0u8; 1];
    let (mut answers, mut after_one_turn) = (0, 0);
    let mut turns_before = TURNS.load(Ordering::Relaxed);
    while stream.recv(&mut buf).expect("packet_compute_server recv") == 1 {
        let turns = TURNS.load(Ordering::Relaxed);
        assert_eq!(stream.send(&buf), Ok(1));
        answers += 1;
        after_one_turn += u32::from(turns - turns_before <= 1);
        turns_before = turns;
    }
    (answers, after_one_turn)
}
