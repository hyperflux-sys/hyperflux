#![no_std]
#![no_main]
extern crate alloc;
use alloc::vec::Vec;
use hyperflux_fluxos::{
    net::TcpStream,
    serial_println,
    time::{Duration, Instant},
};
use resource_efficiency_guest::*;
hyperflux_fluxos::entry!(main);
fn main() {
    let rounds = env("ROUNDS", 10000);
    let wait = env("WAIT_US", 1000);
    let seconds = env("SECONDS", 2);
    let warmup = env("WARMUP_SECONDS", 3);
    let trace = env("TRACE", 1);
    let expected = expected(rounds);
    let s = TcpStream::connect_raw(0x0a4d0002, 9400).unwrap();
    let mut records = Vec::with_capacity(100000);
    let warm = Instant::now();
    let mut begin = 0;
    let end;
    let mut id = 0;
    let mut measured_start = None;
    loop {
        let measured = warm.elapsed() >= Duration::from_secs(warmup);
        if measured && measured_start.is_none() {
            measured_start = Some(Instant::now());
            begin = tsc();
        }
        if measured_start.is_some_and(|t| t.elapsed() >= Duration::from_secs(seconds)) {
            end = tsc();
            break;
        }
        let a = tsc();
        send(&s, &[id, rounds, trace]);
        assert_eq!(recv::<1>(&s)[0], id);
        let delay_start = tsc();
        // Dedicated responder core. Busy wait avoids timer quantization; HP blocks in recv.
        let d = Instant::now();
        while d.elapsed() < Duration::from_micros(wait) {
            core::hint::spin_loop();
        }
        let delay_end = tsc();
        send(&s, &[id, NONCE]);
        let r = recv::<WORDS>(&s);
        let b = tsc();
        assert_eq!(r[0], id);
        for i in 0..8 {
            if r[8 + i * 5 + 4] != expected[i] {
                serial_println!("BAD,{},{},{:?}", id, i, r);
                panic!("wrong output");
            }
        }
        if measured {
            assert!(records.len() < 1000000, "record limit");
            records.push((a, b, delay_start, delay_end, r));
        }
        id += 1;
    }
    send(&s, &[u64::MAX, 0, 0]);
    export(format_args!(
        "WINDOW,{},{},{},{}\n",
        begin,
        end,
        records.len(),
        id
    ));
    let columns = columns(trace != 0);
    export(format_args!("PACKED_HP,{},{}\n", columns, records.len()));
    let mut previous = alloc::vec![0u64;columns];
    let mut packed = Vec::new();
    for (a, b, c, d, r) in records {
        let row = row([a, b, c, d], &r, trace != 0);
        pack_row(&row, &mut previous, &mut packed);
        if packed.len() > 65536 {
            export_packed(&packed);
            packed.clear();
        }
    }
    export_packed(&packed);
    export(format_args!("PACKED_END\n"));
    serial_println!("PEER_DONE");
}
