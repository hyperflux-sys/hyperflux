#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use hyperflux_fluxos::fluxos;
use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println, spawn_closure};
use webserver_common::{
    RunConfig, build_error_response_into, build_response_into, find_header_end, parse_request,
    parse_run_cfg,
};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;
const PROFILE_DEFAULT_PRINT_EVERY: u64 = 50_000;

fn main() {
    let cfg = load_config();
    init_request_profile();
    serial_println!(
        "webserver_hyperflux: starting port={} max_connections={} default_compute_iters={} max_header_bytes={}",
        cfg.port,
        cfg.max_connections,
        cfg.default_compute_iters,
        cfg.max_header_bytes
    );

    let listener = match TcpListener::bind(cfg.port, LISTEN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("webserver_hyperflux: bind failed: {:?}", e);
            return;
        }
    };

    let cfg = Arc::new(cfg);
    let mut handles = Vec::new();
    let mut accepted = 0usize;
    while accepted < cfg.max_connections {
        let stream = match listener.accept() {
            Ok(stream) => stream,
            Err(e) => {
                serial_println!("webserver_hyperflux: accept failed: {:?}", e);
                break;
            }
        };
        let cfg_for_conn = cfg.clone();
        match spawn_closure(Box::new(move || serve_connection(stream, *cfg_for_conn))) {
            Ok(handle) => {
                handles.push(handle);
                accepted += 1;
            }
            Err(e) => {
                serial_println!("webserver_hyperflux: spawn failed: {:?}", e);
                break;
            }
        }
    }

    for handle in handles {
        handle.join();
    }
}

fn load_config() -> RunConfig {
    let Some(cfg) = read_attached_run_cfg() else {
        return RunConfig::default();
    };
    cfg
}

fn read_attached_run_cfg() -> Option<RunConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match parse_run_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!("webserver_hyperflux: ignoring invalid run.cfg: {}", e);
            None
        }
    }
}

fn serve_connection(stream: TcpStream, cfg: RunConfig) {
    let mut header = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    let mut response = Vec::with_capacity(256);
    loop {
        let profiling = request_profile_enabled();
        let req_start = profile_tsc(profiling);
        let Some(read_io) = read_request_header(
            &stream,
            cfg.max_header_bytes,
            &mut header,
            &mut chunk,
            profiling,
        ) else {
            return;
        };
        let read_end = profile_tsc(profiling);
        match parse_request(&header, cfg) {
            Ok(request) => {
                let parse_end = profile_tsc(profiling);
                build_response_into(request.endpoint, request.keep_alive, &mut response);
                let build_end = profile_tsc(profiling);
                let send_result = send_all(&stream, &response, profiling);
                let send_end = profile_tsc(profiling);
                if profiling {
                    record_request_profile(RequestTiming {
                        req_start,
                        read_end,
                        parse_end,
                        build_end,
                        send_end,
                        read_io,
                        send_io: send_result.io,
                    });
                }
                if !send_result.ok || !request.keep_alive {
                    return;
                }
            }
            Err(error) => {
                let parse_end = profile_tsc(profiling);
                build_error_response_into(error.status(), false, &mut response);
                let build_end = profile_tsc(profiling);
                let send_result = send_all(&stream, &response, profiling);
                let send_end = profile_tsc(profiling);
                if profiling {
                    record_request_profile(RequestTiming {
                        req_start,
                        read_end,
                        parse_end,
                        build_end,
                        send_end,
                        read_io,
                        send_io: send_result.io,
                    });
                }
                return;
            }
        }
    }
}

fn read_request_header(
    stream: &TcpStream,
    max_header_bytes: usize,
    header: &mut Vec<u8>,
    chunk: &mut [u8; 512],
    profile: bool,
) -> Option<IoProfile> {
    header.clear();
    let mut io = IoProfile::default();
    loop {
        if header.len() >= max_header_bytes {
            return None;
        }
        let recv_start = profile_tsc(profile);
        let n = match stream.recv(chunk) {
            Ok(0) => return None,
            Ok(n) => n,
            Err(e) => {
                serial_println!("webserver_hyperflux: recv failed: {:?}", e);
                return None;
            }
        };
        let recv_end = profile_tsc(profile);
        if profile {
            let cycles = elapsed_cycles(recv_start, recv_end);
            PROFILE_RECV_CALL.record(cycles);
            io.calls = io.calls.saturating_add(1);
            io.bytes = io.bytes.saturating_add(n as u64);
            io.cycles = io.cycles.saturating_add(cycles);
        }
        header.extend_from_slice(&chunk[..n]);
        if let Some(end) = find_header_end(&header) {
            header.truncate(end);
            return Some(io);
        }
    }
}

fn send_all(stream: &TcpStream, mut buf: &[u8], profile: bool) -> SendResult {
    let mut io = IoProfile::default();
    while !buf.is_empty() {
        let send_start = profile_tsc(profile);
        match stream.send(buf) {
            Ok(0) => return SendResult { ok: false, io },
            Ok(n) => {
                let send_end = profile_tsc(profile);
                if profile {
                    let cycles = elapsed_cycles(send_start, send_end);
                    PROFILE_SEND_CALL.record(cycles);
                    io.calls = io.calls.saturating_add(1);
                    io.bytes = io.bytes.saturating_add(n as u64);
                    io.cycles = io.cycles.saturating_add(cycles);
                }
                buf = &buf[n..];
            }
            Err(e) => {
                serial_println!("webserver_hyperflux: send failed: {:?}", e);
                return SendResult { ok: false, io };
            }
        }
    }
    SendResult { ok: true, io }
}

#[derive(Clone, Copy, Default)]
struct IoProfile {
    calls: u64,
    bytes: u64,
    cycles: u64,
}

struct SendResult {
    ok: bool,
    io: IoProfile,
}

#[derive(Clone, Copy)]
struct RequestTiming {
    req_start: u64,
    read_end: u64,
    parse_end: u64,
    build_end: u64,
    send_end: u64,
    read_io: IoProfile,
    send_io: IoProfile,
}

const PROFILE_BUCKETS: usize = 64;

struct StageProfile {
    name: &'static str,
    count: AtomicU64,
    sum_cycles: AtomicU64,
    max_cycles: AtomicU64,
    buckets: [AtomicU64; PROFILE_BUCKETS],
}

impl StageProfile {
    const fn new(name: &'static str) -> Self {
        Self {
            name,
            count: AtomicU64::new(0),
            sum_cycles: AtomicU64::new(0),
            max_cycles: AtomicU64::new(0),
            buckets: [const { AtomicU64::new(0) }; PROFILE_BUCKETS],
        }
    }

    fn record(&self, cycles: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_cycles.fetch_add(cycles, Ordering::Relaxed);
        self.max_cycles.fetch_max(cycles, Ordering::Relaxed);
        self.buckets[bucket_index(cycles)].fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> StageSnapshot {
        let count = self.count.load(Ordering::Relaxed);
        let sum_cycles = self.sum_cycles.load(Ordering::Relaxed);
        StageSnapshot {
            name: self.name,
            count,
            avg_cycles: if count == 0 { 0 } else { sum_cycles / count },
            p50_cycles: self.percentile_cycles(count, 500),
            p95_cycles: self.percentile_cycles(count, 950),
            p99_cycles: self.percentile_cycles(count, 990),
            p999_cycles: self.percentile_cycles(count, 999),
            max_cycles: self.max_cycles.load(Ordering::Relaxed),
        }
    }

    fn percentile_cycles(&self, count: u64, percentile_per_mille: u64) -> u64 {
        if count == 0 {
            return 0;
        }
        let target = count
            .saturating_mul(percentile_per_mille)
            .saturating_add(999)
            / 1000;
        let mut seen = 0u64;
        for (idx, bucket) in self.buckets.iter().enumerate() {
            seen = seen.saturating_add(bucket.load(Ordering::Relaxed));
            if seen >= target {
                return bucket_upper_cycles(idx);
            }
        }
        u64::MAX
    }
}

struct StageSnapshot {
    name: &'static str,
    count: u64,
    avg_cycles: u64,
    p50_cycles: u64,
    p95_cycles: u64,
    p99_cycles: u64,
    p999_cycles: u64,
    max_cycles: u64,
}

static PROFILE_ENABLED: AtomicBool = AtomicBool::new(false);
static PROFILE_PRINT_EVERY: AtomicU64 = AtomicU64::new(PROFILE_DEFAULT_PRINT_EVERY);
static PROFILE_REQUESTS: AtomicU64 = AtomicU64::new(0);
static PROFILE_RECV_CALLS: AtomicU64 = AtomicU64::new(0);
static PROFILE_RECV_BYTES: AtomicU64 = AtomicU64::new(0);
static PROFILE_RECV_CYCLES: AtomicU64 = AtomicU64::new(0);
static PROFILE_SEND_CALLS: AtomicU64 = AtomicU64::new(0);
static PROFILE_SEND_BYTES: AtomicU64 = AtomicU64::new(0);
static PROFILE_SEND_CYCLES: AtomicU64 = AtomicU64::new(0);

static PROFILE_TOTAL: StageProfile = StageProfile::new("total");
static PROFILE_READ: StageProfile = StageProfile::new("read_header");
static PROFILE_PARSE: StageProfile = StageProfile::new("parse");
static PROFILE_BUILD: StageProfile = StageProfile::new("build");
static PROFILE_SEND: StageProfile = StageProfile::new("send_all");
static PROFILE_RECV_CALL: StageProfile = StageProfile::new("recv_call");
static PROFILE_SEND_CALL: StageProfile = StageProfile::new("send_call");

fn init_request_profile() {
    let enabled = fluxos::runtime::env_var("WEBSERVER_PROFILE").is_some_and(env_enabled);
    PROFILE_ENABLED.store(enabled, Ordering::Relaxed);
    if !enabled {
        return;
    }
    let print_every = fluxos::runtime::env_var("WEBSERVER_PROFILE_PRINT_EVERY")
        .and_then(parse_u64)
        .filter(|value| *value > 0)
        .unwrap_or(PROFILE_DEFAULT_PRINT_EVERY);
    PROFILE_PRINT_EVERY.store(print_every, Ordering::Relaxed);
    serial_println!(
        "webserver_profile enabled print_every={} buckets=log2_cycles",
        print_every
    );
}

#[inline(always)]
fn request_profile_enabled() -> bool {
    PROFILE_ENABLED.load(Ordering::Relaxed)
}

#[inline(always)]
fn profile_tsc(enabled: bool) -> u64 {
    if enabled { read_tsc_serialized() } else { 0 }
}

#[inline(always)]
fn elapsed_cycles(start: u64, end: u64) -> u64 {
    end.saturating_sub(start)
}

fn record_request_profile(timing: RequestTiming) {
    PROFILE_TOTAL.record(elapsed_cycles(timing.req_start, timing.send_end));
    PROFILE_READ.record(elapsed_cycles(timing.req_start, timing.read_end));
    PROFILE_PARSE.record(elapsed_cycles(timing.read_end, timing.parse_end));
    PROFILE_BUILD.record(elapsed_cycles(timing.parse_end, timing.build_end));
    PROFILE_SEND.record(elapsed_cycles(timing.build_end, timing.send_end));

    PROFILE_RECV_CALLS.fetch_add(timing.read_io.calls, Ordering::Relaxed);
    PROFILE_RECV_BYTES.fetch_add(timing.read_io.bytes, Ordering::Relaxed);
    PROFILE_RECV_CYCLES.fetch_add(timing.read_io.cycles, Ordering::Relaxed);
    PROFILE_SEND_CALLS.fetch_add(timing.send_io.calls, Ordering::Relaxed);
    PROFILE_SEND_BYTES.fetch_add(timing.send_io.bytes, Ordering::Relaxed);
    PROFILE_SEND_CYCLES.fetch_add(timing.send_io.cycles, Ordering::Relaxed);

    let requests = PROFILE_REQUESTS.fetch_add(1, Ordering::Relaxed) + 1;
    let print_every = PROFILE_PRINT_EVERY.load(Ordering::Relaxed);
    if print_every != 0 && requests % print_every == 0 {
        print_request_profile(requests);
    }
}

fn print_request_profile(requests: u64) {
    let recv_calls = PROFILE_RECV_CALLS.load(Ordering::Relaxed);
    let recv_bytes = PROFILE_RECV_BYTES.load(Ordering::Relaxed);
    let recv_cycles = PROFILE_RECV_CYCLES.load(Ordering::Relaxed);
    let send_calls = PROFILE_SEND_CALLS.load(Ordering::Relaxed);
    let send_bytes = PROFILE_SEND_BYTES.load(Ordering::Relaxed);
    let send_cycles = PROFILE_SEND_CYCLES.load(Ordering::Relaxed);
    serial_println!(
        "webserver_profile summary requests={} recv_calls={} recv_bytes={} recv_avg_cycles={} send_calls={} send_bytes={} send_avg_cycles={}",
        requests,
        recv_calls,
        recv_bytes,
        avg_cycles(recv_cycles, recv_calls),
        send_calls,
        send_bytes,
        avg_cycles(send_cycles, send_calls)
    );
    print_stage_profile(PROFILE_TOTAL.snapshot());
    print_stage_profile(PROFILE_READ.snapshot());
    print_stage_profile(PROFILE_PARSE.snapshot());
    print_stage_profile(PROFILE_BUILD.snapshot());
    print_stage_profile(PROFILE_SEND.snapshot());
    print_stage_profile(PROFILE_RECV_CALL.snapshot());
    print_stage_profile(PROFILE_SEND_CALL.snapshot());
}

fn print_stage_profile(snapshot: StageSnapshot) {
    serial_println!(
        "webserver_profile stage={} count={} avg_cycles={} p50_cycles={} p95_cycles={} p99_cycles={} p999_cycles={} max_cycles={}",
        snapshot.name,
        snapshot.count,
        snapshot.avg_cycles,
        snapshot.p50_cycles,
        snapshot.p95_cycles,
        snapshot.p99_cycles,
        snapshot.p999_cycles,
        snapshot.max_cycles
    );
}

fn avg_cycles(total: u64, count: u64) -> u64 {
    if count == 0 { 0 } else { total / count }
}

fn bucket_index(cycles: u64) -> usize {
    if cycles <= 1 {
        return 0;
    }
    let idx = u64::BITS as usize - (cycles - 1).leading_zeros() as usize;
    idx.min(PROFILE_BUCKETS - 1)
}

fn bucket_upper_cycles(idx: usize) -> u64 {
    if idx >= 63 { u64::MAX } else { 1u64 << idx }
}

fn env_enabled(value: &str) -> bool {
    value != "0" && !value.eq_ignore_ascii_case("false")
}

fn parse_u64(value: &str) -> Option<u64> {
    let mut out = 0u64;
    if value.is_empty() {
        return None;
    }
    for b in value.bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        out = out.checked_mul(10)?.checked_add((b - b'0') as u64)?;
    }
    Some(out)
}
