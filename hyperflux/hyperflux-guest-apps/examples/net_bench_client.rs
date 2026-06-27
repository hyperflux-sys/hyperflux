#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use hyperflux_fluxos::sync::Barrier;
use hyperflux_fluxos::{serial_println, thread, time};

hyperflux_fluxos::entry!(main);

const DEFAULT_PEER: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 1);
const DEFAULT_PORT: u16 = 34100;
const DEFAULT_RTT_WARMUP: usize = 1_000;
const DEFAULT_RTT_ITERS: usize = 20_000;
const DEFAULT_BULK_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_CHUNK_SIZE: usize = 16 * 1024;
const HEADER_LEN: usize = 24;
const RTT_PAYLOAD_MAX: usize = 16 * 1024;
const THROUGHPUT_CHUNK_MAX: usize = 128 * 1024;
const DEFAULT_PAYLOADS: &[usize] = &[8, 64, 512, 1400];
const CLIENT_SEED: u8 = 0x59;
const SERVER_SEED: u8 = 0xc7;
const BULK_UPLOAD_ACK: u8 = 0xa6;
const BULK_DOWNLOAD_GO: u8 = 0x6a;
const THROUGHPUT_UPLOAD: u8 = 0x1;
const THROUGHPUT_DOWNLOAD: u8 = 0x2;
const THROUGHPUT_BOTH: u8 = THROUGHPUT_UPLOAD | THROUGHPUT_DOWNLOAD;
const DEFAULT_CONNECTIONS: usize = 1;
const DEFAULT_TRACE_EVERY: usize = 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ThroughputPayloadMode {
    Pattern,
    Zero,
}

impl ThroughputPayloadMode {
    fn from_env() -> Self {
        match runtime::env_var("HF_NET_BENCH_PAYLOAD_MODE").as_deref() {
            Some("zero") | Some("netperf") | Some("unchecked-zero") => Self::Zero,
            _ => Self::Pattern,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Pattern => "pattern",
            Self::Zero => "zero",
        }
    }
}

#[derive(Clone, Copy)]
struct RttSample {
    payload_len: usize,
    iteration: usize,
    duration_ns: u64,
}

fn env_u16(key: &str, default: u16) -> u16 {
    runtime::env_var(key)
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    runtime::env_var(key)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    runtime::env_var(key)
        .map(|value| matches!(value, "1" | "true" | "yes" | "on"))
        .unwrap_or(default)
}

fn trace_progress_enabled() -> bool {
    env_bool("HF_NET_BENCH_TRACE_PROGRESS", false)
}

fn trace_every() -> usize {
    env_usize("HF_NET_BENCH_TRACE_EVERY", DEFAULT_TRACE_EVERY).max(1)
}

#[derive(Clone, Copy)]
struct TraceCtx {
    enabled: bool,
    every: usize,
    connection: usize,
    phase: &'static str,
}

impl TraceCtx {
    fn new(enabled: bool, every: usize, connection: usize, phase: &'static str) -> Self {
        Self {
            enabled,
            every: every.max(1),
            connection,
            phase,
        }
    }
}

fn trace_progress(trace: TraceCtx, previous: usize, current: usize, total: usize) {
    if !trace.enabled {
        return;
    }
    if current == total || previous / trace.every != current / trace.every {
        serial_println!(
            "net_bench_client: conn {} {} progress {}/{}",
            trace.connection,
            trace.phase,
            current,
            total
        );
    }
}

fn parse_ipv4(value: &str) -> Option<Ipv4Addr> {
    let mut parts = value.split('.');
    let a = parts.next()?.parse::<u8>().ok()?;
    let b = parts.next()?.parse::<u8>().ok()?;
    let c = parts.next()?.parse::<u8>().ok()?;
    let d = parts.next()?.parse::<u8>().ok()?;
    parts.next().is_none().then_some(Ipv4Addr::new(a, b, c, d))
}

fn peer_ip() -> Ipv4Addr {
    runtime::env_var("HF_NET_BENCH_PEER")
        .and_then(parse_ipv4)
        .unwrap_or(DEFAULT_PEER)
}

fn duration_ns(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

fn payload_sizes() -> Vec<usize> {
    let Some(raw) = runtime::env_var("HF_NET_BENCH_PAYLOADS") else {
        return DEFAULT_PAYLOADS.to_vec();
    };
    let mut out = Vec::new();
    for value in raw.split(',') {
        if let Ok(size) = value.parse::<usize>()
            && size > 0
            && size <= RTT_PAYLOAD_MAX
        {
            out.push(size);
        }
    }
    if out.is_empty() {
        DEFAULT_PAYLOADS.to_vec()
    } else {
        out
    }
}

fn throughput_directions() -> u8 {
    let Some(raw) = runtime::env_var("HF_NET_BENCH_THROUGHPUT_DIRECTIONS") else {
        return THROUGHPUT_BOTH;
    };
    let mut flags = 0;
    for value in raw.split(',') {
        match value {
            "upload" => flags |= THROUGHPUT_UPLOAD,
            "download" => flags |= THROUGHPUT_DOWNLOAD,
            _ => {}
        }
    }
    if flags == 0 { THROUGHPUT_BOTH } else { flags }
}

fn send_all(stream: &TcpStream, mut data: &[u8]) {
    while !data.is_empty() {
        let written = stream.send(data).expect("net_bench_client send");
        assert!(written > 0, "net_bench_client send made no progress");
        data = &data[written..];
    }
}

fn recv_exact(stream: &TcpStream, mut data: &mut [u8]) {
    while !data.is_empty() {
        let read = stream.recv(data).expect("net_bench_client recv");
        assert!(read > 0, "peer closed before expected data arrived");
        let (_, rest) = data.split_at_mut(read);
        data = rest;
    }
}

fn header(magic: &[u8; 4]) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    header[..4].copy_from_slice(magic);
    header
}

fn pattern_byte(offset: usize, seed: u8) -> u8 {
    seed ^ (offset as u8).wrapping_mul(37) ^ ((offset >> 8) as u8).wrapping_mul(13)
}

fn fill_pattern(buf: &mut [u8], offset: usize, seed: u8) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(offset + idx, seed);
    }
}

fn run_rtt_phase(
    stream: &TcpStream,
    payloads: &[usize],
    warmup: usize,
    iterations: usize,
) -> Vec<RttSample> {
    let mut samples = Vec::new();
    let mut tx = [0u8; RTT_PAYLOAD_MAX];
    let mut rx = [0u8; RTT_PAYLOAD_MAX];
    for &payload_len in payloads {
        fill_pattern(&mut tx[..payload_len], 0, CLIENT_SEED);

        let total = warmup + iterations;
        let mut hdr = header(b"RTT1");
        hdr[4..8].copy_from_slice(&(payload_len as u32).to_le_bytes());
        hdr[8..12].copy_from_slice(&(total as u32).to_le_bytes());
        send_all(stream, &hdr);

        for iter in 0..total {
            let start = time::Instant::now();
            send_all(stream, &tx[..payload_len]);
            recv_exact(stream, &mut rx[..payload_len]);
            let elapsed = start.elapsed();
            assert_eq!(&rx[..payload_len], &tx[..payload_len]);
            if iter >= warmup {
                samples.push(RttSample {
                    payload_len,
                    iteration: iter - warmup,
                    duration_ns: duration_ns(elapsed),
                });
            }
        }
    }
    samples
}

fn send_payload(
    stream: &TcpStream,
    total: usize,
    chunk_size: usize,
    seed: u8,
    trace: TraceCtx,
    payload_mode: ThroughputPayloadMode,
) {
    let mut offset = 0;
    let chunk_size = chunk_size.min(THROUGHPUT_CHUNK_MAX).max(1);
    let mut buf = Vec::new();
    buf.resize(chunk_size, 0);
    while offset < total {
        let len = core::cmp::min(chunk_size, total - offset);
        if payload_mode == ThroughputPayloadMode::Pattern {
            fill_pattern(&mut buf[..len], offset, seed);
        }
        send_all(stream, &buf[..len]);
        let previous = offset;
        offset += len;
        if trace.enabled {
            trace_progress(trace, previous, offset, total);
        }
    }
}

fn recv_payload(
    stream: &TcpStream,
    total: usize,
    chunk_size: usize,
    seed: u8,
    trace: TraceCtx,
    payload_mode: ThroughputPayloadMode,
) {
    let mut offset = 0;
    let chunk_size = chunk_size.min(THROUGHPUT_CHUNK_MAX).max(1);
    let mut buf = Vec::new();
    let mut expected = Vec::new();
    buf.resize(chunk_size, 0);
    expected.resize(chunk_size, 0);
    while offset < total {
        let len = core::cmp::min(chunk_size, total - offset);
        recv_exact(stream, &mut buf[..len]);
        if payload_mode == ThroughputPayloadMode::Pattern {
            fill_pattern(&mut expected[..len], offset, seed);
            assert_eq!(&buf[..len], &expected[..len]);
        }
        let previous = offset;
        offset += len;
        if trace.enabled {
            trace_progress(trace, previous, offset, total);
        }
    }
}

fn run_bulk_phase(
    stream: &TcpStream,
    total: usize,
    chunk_size: usize,
    directions: u8,
    connection: usize,
    trace_enabled: bool,
    trace_every: usize,
    payload_mode: ThroughputPayloadMode,
) -> (Option<u64>, Option<u64>) {
    let mut hdr = header(b"BLK1");
    hdr[4..12].copy_from_slice(&(total as u64).to_le_bytes());
    hdr[12..16].copy_from_slice(&(chunk_size as u32).to_le_bytes());
    hdr[16] = CLIENT_SEED;
    hdr[17] = SERVER_SEED;
    hdr[18] = directions;
    send_all(stream, &hdr);
    if trace_enabled {
        serial_println!(
            "net_bench_client: conn {} bulk header sent directions={} total={} chunk={} payload_mode={}",
            connection,
            directions,
            total,
            chunk_size,
            payload_mode.as_str()
        );
    }

    let upload_ns = if directions & THROUGHPUT_UPLOAD != 0 {
        if trace_enabled {
            serial_println!("net_bench_client: conn {} upload start", connection);
        }
        let upload_start = time::Instant::now();
        send_payload(
            stream,
            total,
            chunk_size,
            CLIENT_SEED,
            TraceCtx::new(trace_enabled, trace_every, connection, "upload-send"),
            payload_mode,
        );
        if trace_enabled {
            serial_println!("net_bench_client: conn {} upload waiting ack", connection);
        }
        let mut ack = [0u8; 1];
        recv_exact(stream, &mut ack);
        assert_eq!(ack[0], BULK_UPLOAD_ACK);
        if trace_enabled {
            serial_println!("net_bench_client: conn {} upload done", connection);
        }
        Some(duration_ns(upload_start.elapsed()))
    } else {
        None
    };

    let download_ns = if directions & THROUGHPUT_DOWNLOAD != 0 {
        if trace_enabled {
            serial_println!("net_bench_client: conn {} download go", connection);
        }
        send_all(stream, &[BULK_DOWNLOAD_GO]);
        let download_start = time::Instant::now();
        recv_payload(
            stream,
            total,
            chunk_size,
            SERVER_SEED,
            TraceCtx::new(trace_enabled, trace_every, connection, "download-recv"),
            payload_mode,
        );
        if trace_enabled {
            serial_println!("net_bench_client: conn {} download done", connection);
        }
        Some(duration_ns(download_start.elapsed()))
    } else {
        None
    };
    (upload_ns, download_ns)
}

fn run_zero_core_phase(stream: &TcpStream) -> u64 {
    let payload = [0xa5u8];
    let mut ack = [0u8; 1];
    let start = time::Instant::now();
    send_all(stream, &payload);
    recv_exact(stream, &mut ack);
    assert_eq!(ack[0], 0x5a);
    duration_ns(start.elapsed())
}

fn run_parallel_bulk_phase(
    addr: SocketAddrV4,
    connections: usize,
    bulk_bytes: usize,
    chunk_size: usize,
    directions: u8,
    payload_mode: ThroughputPayloadMode,
) -> u64 {
    assert!(
        directions == THROUGHPUT_UPLOAD || directions == THROUGHPUT_DOWNLOAD,
        "parallel throughput requires one direction per session"
    );
    let ready = Arc::new(Barrier::new(connections + 1));
    let start = Arc::new(AtomicBool::new(false));
    let trace_enabled = trace_progress_enabled();
    let trace_every = trace_every();
    let mut handles = Vec::new();
    for connection in 0..connections {
        let ready = Arc::clone(&ready);
        let start = Arc::clone(&start);
        let handle = thread::spawn_closure(Box::new(move || {
            let stream = connect_with_retries(addr);
            serial_println!("net_bench_client: connection {} ready", connection);
            ready.wait();
            while !start.load(Ordering::Acquire) {
                thread::yield_now();
            }
            if trace_enabled {
                serial_println!("net_bench_client: connection {} started", connection);
            }
            let _ = run_bulk_phase(
                &stream,
                bulk_bytes,
                chunk_size,
                directions,
                connection,
                trace_enabled,
                trace_every,
                payload_mode,
            );
            if trace_enabled {
                serial_println!("net_bench_client: connection {} bulk complete", connection);
            }
            send_all(&stream, &header(b"DON1"));
            stream.close();
            if trace_enabled {
                serial_println!("net_bench_client: connection {} closed", connection);
            }
        }))
        .expect("net_bench_client spawn parallel worker");
        handles.push(handle);
    }

    ready.wait();
    if trace_enabled {
        serial_println!("net_bench_client: all connections ready; releasing start");
    }
    let phase_start = time::Instant::now();
    start.store(true, Ordering::Release);
    for handle in handles {
        handle.join();
    }
    duration_ns(phase_start.elapsed())
}

fn connect_with_retries(addr: SocketAddrV4) -> TcpStream {
    for _ in 0..1_000 {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(_) => thread::yield_now(),
        }
    }
    panic!("net_bench_client: connect failed");
}

fn print_rtt_samples(flow: &str, samples: &[RttSample]) {
    for sample in samples {
        serial_println!(
            "BENCH_JSON {{\"kind\":\"rtt_sample\",\"flow\":\"{}\",\"payload_len\":{},\"iteration\":{},\"duration_ns\":{}}}",
            flow,
            sample.payload_len,
            sample.iteration,
            sample.duration_ns
        );
    }
}

fn main() {
    let flow = runtime::env_var("HF_NET_BENCH_FLOW").unwrap_or("guest_to_peer");
    let phases = runtime::env_var("HF_NET_BENCH_PHASES").unwrap_or("rtt,throughput");
    let port = env_u16("HF_NET_BENCH_PORT", DEFAULT_PORT);
    let peer = peer_ip();
    let addr = SocketAddrV4::new(peer, port);
    let bulk_bytes = env_usize("HF_NET_BENCH_BULK_BYTES", DEFAULT_BULK_BYTES);
    let chunk_size = env_usize("HF_NET_BENCH_CHUNK_SIZE", DEFAULT_CHUNK_SIZE)
        .min(THROUGHPUT_CHUNK_MAX)
        .max(1);
    let directions = throughput_directions();
    let connections = env_usize("HF_NET_BENCH_CONNECTIONS", DEFAULT_CONNECTIONS).max(1);
    let payload_mode = ThroughputPayloadMode::from_env();

    serial_println!("net_bench_client: starting");
    if connections > 1 {
        assert!(
            phases == "throughput",
            "parallel connection mode is throughput-only"
        );
        let elapsed_ns = run_parallel_bulk_phase(
            addr,
            connections,
            bulk_bytes,
            chunk_size,
            directions,
            payload_mode,
        );
        let direction = if directions == THROUGHPUT_UPLOAD {
            "upload"
        } else {
            "download"
        };
        serial_println!(
            "BENCH_JSON {{\"kind\":\"throughput_sample\",\"flow\":\"{}\",\"direction\":\"{}\",\"bytes\":{},\"duration_ns\":{}}}",
            flow,
            direction,
            bulk_bytes * connections,
            elapsed_ns
        );
        serial_println!("net_bench_client: success");
        return;
    }

    let stream = connect_with_retries(addr);
    serial_println!("net_bench_client: connected");

    if phases.contains("zero_core") {
        let latency_ns = run_zero_core_phase(&stream);
        serial_println!(
            "BENCH_JSON {{\"kind\":\"zero_core_sample\",\"flow\":\"{}\",\"duration_ns\":{}}}",
            flow,
            latency_ns
        );
    } else {
        let payloads = payload_sizes();
        let warmup = env_usize("HF_NET_BENCH_RTT_WARMUP", DEFAULT_RTT_WARMUP);
        let iterations = env_usize("HF_NET_BENCH_RTT_ITERS", DEFAULT_RTT_ITERS);

        if phases.contains("rtt") {
            let samples = run_rtt_phase(&stream, &payloads, warmup, iterations);
            if env_bool("HF_NET_BENCH_PRINT_SAMPLES", true) {
                print_rtt_samples(flow, &samples);
            }
        }

        if phases.contains("throughput") {
            let trace_enabled = trace_progress_enabled();
            let (upload_ns, download_ns) = run_bulk_phase(
                &stream,
                bulk_bytes,
                chunk_size,
                directions,
                0,
                trace_enabled,
                trace_every(),
                payload_mode,
            );
            if let Some(upload_ns) = upload_ns {
                serial_println!(
                    "BENCH_JSON {{\"kind\":\"throughput_sample\",\"flow\":\"{}\",\"direction\":\"upload\",\"bytes\":{},\"duration_ns\":{}}}",
                    flow,
                    bulk_bytes,
                    upload_ns
                );
            }
            if let Some(download_ns) = download_ns {
                serial_println!(
                    "BENCH_JSON {{\"kind\":\"throughput_sample\",\"flow\":\"{}\",\"direction\":\"download\",\"bytes\":{},\"duration_ns\":{}}}",
                    flow,
                    bulk_bytes,
                    download_ns
                );
            }
            send_all(&stream, &header(b"DON1"));
        }
    }

    stream.close();
    serial_println!("net_bench_client: success");
}
