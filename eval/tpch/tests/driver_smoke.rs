//! Smoke tests for the tpch-driver TCP query loop.
//!
//! These integration tests spin up an in-process stub TCP server that echoes
//! synthetic 4-TSC replies and verify that:
//!   1. `parse_q1_reply` correctly parses all header + aggregate group fields.
//!   2. `parse_q6_reply` correctly parses the 4 TSC fields + u128 result.
//!   3. An HDR histogram built from real wall-clock RTTs has P50 and P95 > 0.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use tpch_dataset_gen::{parse_q1_reply, parse_q6_reply, QueryPayload};

// ── Wire-format helpers ───────────────────────────────────────────────────────

/// Build a synthetic 264-byte Q1 reply with the given TSC values and 4 groups.
fn make_q1_reply(
    query_id: u32,
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
) -> [u8; 264] {
    // Group keys in canonical ORDER BY order: (A,F), (N,F), (N,O), (R,F).
    const GROUP_RF: [u8; 4] = [b'A', b'N', b'N', b'R'];
    const GROUP_LS: [u8; 4] = [b'F', b'F', b'O', b'F'];

    let mut buf = [0u8; 264];
    let mut off = 0usize;

    macro_rules! w32 {
        ($v:expr) => {
            buf[off..off + 4].copy_from_slice(&($v as u32).to_le_bytes());
            off += 4;
        };
    }
    macro_rules! w64 {
        ($v:expr) => {
            buf[off..off + 8].copy_from_slice(&($v as u64).to_le_bytes());
            off += 8;
        };
    }

    // Header (40 bytes).
    w32!(query_id);
    w64!(submit_tsc);
    w64!(exec_start_tsc);
    w64!(exec_end_tsc);
    w64!(reply_tsc);
    w32!(4u32); // result_count

    // 4 × 56-byte group records.
    for i in 0usize..4 {
        buf[off]     = GROUP_RF[i];
        buf[off + 1] = GROUP_LS[i];
        buf[off + 2] = 0; // _pad
        buf[off + 3] = 0; // _pad
        off += 4;
        w32!(0u32); // _pad2
        w64!(100u64 * (i as u64 + 1)); // sum_qty
        w64!(50_000u64);               // sum_base_price
        w64!(47_500u64);               // sum_disc_price
        w64!(48_450u64);               // sum_charge
        w64!(50u64);                   // sum_disc
        w64!(1_000u64);                // count
    }

    assert_eq!(off, 264, "make_q1_reply: wrong byte count");
    buf
}

/// Build a synthetic 48-byte Q6 reply.
fn make_q6_reply(
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
    result: u128,
) -> [u8; 48] {
    let mut buf = [0u8; 48];
    buf[0..8].copy_from_slice(&submit_tsc.to_le_bytes());
    buf[8..16].copy_from_slice(&exec_start_tsc.to_le_bytes());
    buf[16..24].copy_from_slice(&exec_end_tsc.to_le_bytes());
    buf[24..32].copy_from_slice(&reply_tsc.to_le_bytes());
    buf[32..40].copy_from_slice(&(result as u64).to_le_bytes());
    buf[40..48].copy_from_slice(&((result >> 64) as u64).to_le_bytes());
    buf
}

/// Fully read `buf.len()` bytes from `stream`.
fn read_exact_tcp(stream: &mut TcpStream, buf: &mut [u8]) {
    let mut got = 0;
    while got < buf.len() {
        got += stream.read(&mut buf[got..]).expect("read_exact_tcp");
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// Spin up a stub Q1 TCP server, drive N queries through parse_q1_reply, build
/// an HDR histogram of RTTs, and assert P50/P95 are populated.
#[test]
fn driver_smoke_q1_histogram_populated() {
    const N: usize = 10;

    // Bind on a random OS-assigned port.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();

    // Stub server: accepts N connections, echoes a synthetic Q1 reply each time.
    let server = std::thread::spawn(move || {
        for iter in 0..N {
            let (mut stream, _) = listener.accept().unwrap();

            // Read the 12-byte Q1 request.
            let mut req = [0u8; 12];
            read_exact_tcp(&mut stream, &mut req);
            let query_id   = u32::from_le_bytes(req[0..4].try_into().unwrap());
            let submit_tsc = u64::from_le_bytes(req[4..12].try_into().unwrap());

            // Write a synthetic reply echoing query_id and submit_tsc.
            let base = 1_000_000u64 + iter as u64 * 50_000;
            let reply = make_q1_reply(
                query_id,
                submit_tsc,
                base,
                base + 40_000,
                base + 45_000,
            );
            stream.write_all(&reply).unwrap();
        }
        // Leave listener open so the shutdown sentinel connection from the
        // client can be accepted (or just let it close — the driver handles it).
    });

    let mut hist: Histogram<u64> =
        Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap();

    for i in 0..N {
        let query_id = (i as u32) + 1;

        let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port)).unwrap();

        // Build and send a Q1 request.
        let mut req = [0u8; 12];
        req[0..4].copy_from_slice(&query_id.to_le_bytes());
        req[4..12].copy_from_slice(&1_234_567u64.to_le_bytes()); // fake submit_tsc
        let t0 = Instant::now();
        stream.write_all(&req).unwrap();

        // Read and parse the 264-byte reply.
        let mut reply_buf = [0u8; 264];
        read_exact_tcp(&mut stream, &mut reply_buf);
        let rtt = t0.elapsed();

        let reply = parse_q1_reply(&reply_buf, "q1", rtt)
            .expect("parse_q1_reply should succeed for well-formed reply");

        // Correctness checks.
        assert_eq!(reply.query_id, query_id, "echoed query_id mismatch");
        assert_eq!(reply.submit_tsc, 1_234_567u64, "echoed submit_tsc mismatch");
        match &reply.payload {
            QueryPayload::Q1(groups) => {
                assert_eq!(groups.len(), 4, "Q1 should have 4 groups");
                assert_eq!(groups[0].returnflag, b'A');
                assert_eq!(groups[0].linestatus, b'F');
                assert_eq!(groups[0].count, 1_000);
                assert_eq!(groups[3].returnflag, b'R');
            }
            other => panic!("expected Q1 payload, got {:?}", other),
        }

        let rtt_ns = (rtt.as_nanos() as u64).max(1);
        hist.record(rtt_ns).unwrap();
    }

    server.join().unwrap();

    // Histogram must contain all N iterations.
    assert_eq!(hist.len(), N as u64, "histogram should contain {} entries", N);

    // P50 and P95 must be strictly > 0: we measured real wall-clock RTTs.
    assert!(
        hist.value_at_quantile(0.50) > 0,
        "P50 must be > 0, got {}",
        hist.value_at_quantile(0.50)
    );
    assert!(
        hist.value_at_quantile(0.95) > 0,
        "P95 must be > 0, got {}",
        hist.value_at_quantile(0.95)
    );
}

/// Verify parse_q6_reply correctly extracts all 4 TSC fields and the u128 result.
#[test]
fn driver_smoke_q6_parse_fields() {
    let result: u128 = 0x_DEAD_BEEF_CAFE_BABE_0123_4567_89AB_CDEFu128;
    let buf = make_q6_reply(
        100_000,  // submit_tsc
        200_000,  // exec_start_tsc
        250_000,  // exec_end_tsc
        260_000,  // reply_tsc
        result,
    );

    let reply = parse_q6_reply(&buf, "q6", Duration::from_micros(500))
        .expect("parse_q6_reply should succeed");

    assert_eq!(reply.query_id,       0,       "Q6 query_id should be 0 (not echoed)");
    assert_eq!(reply.submit_tsc,     100_000, "submit_tsc mismatch");
    assert_eq!(reply.exec_start_tsc, 200_000, "exec_start_tsc mismatch");
    assert_eq!(reply.exec_end_tsc,   250_000, "exec_end_tsc mismatch");
    assert_eq!(reply.reply_tsc,      260_000, "reply_tsc mismatch");
    assert_eq!(reply.rtt, Duration::from_micros(500), "rtt mismatch");

    match reply.payload {
        QueryPayload::Q6(v) => assert_eq!(v, result, "Q6 u128 result mismatch"),
        other => panic!("expected Q6 payload, got {:?}", other),
    }
}

/// Verify parse_q1_reply returns None for wrong-length buffers.
#[test]
fn driver_smoke_q1_parse_rejects_wrong_length() {
    assert!(
        parse_q1_reply(&[0u8; 263], "q1", Duration::ZERO).is_none(),
        "should reject 263-byte buffer"
    );
    assert!(
        parse_q1_reply(&[0u8; 265], "q1", Duration::ZERO).is_none(),
        "should reject 265-byte buffer"
    );
    assert!(
        parse_q1_reply(&[], "q1", Duration::ZERO).is_none(),
        "should reject empty buffer"
    );
}

/// Verify parse_q6_reply returns None for wrong-length buffers.
#[test]
fn driver_smoke_q6_parse_rejects_wrong_length() {
    assert!(
        parse_q6_reply(&[0u8; 47], "q6", Duration::ZERO).is_none(),
        "should reject 47-byte buffer"
    );
    assert!(
        parse_q6_reply(&[0u8; 49], "q6", Duration::ZERO).is_none(),
        "should reject 49-byte buffer"
    );
}
