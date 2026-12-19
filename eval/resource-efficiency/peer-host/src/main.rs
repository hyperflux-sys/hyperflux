//! Native resource-efficiency peer for two-host testbeds.
//!
//! On one host the peer is the FluxOS guest `guest/src/bin/peer.rs`, a VM on
//! the same Fluxion as HP and LP. On a two-host testbed the peer is this
//! program on the client host, reaching HP over the experiment NIC. It runs
//! the same exchange as the guest (request, busy-wait responder delay, nonce,
//! 64-word reply), checks every reply against the same recurrence, and prints
//! the same `WINDOW`/`PACKED_HP`/`DATA`/`PACKED_END`/`PEER_DONE` lines, so
//! `codec.py` and `analyze.py` read either peer.
//!
//! The guest peer stamps the server's TSC; this program stamps the client's.
//! It probes `tsc-sync serve` on the server before connecting and after the
//! last exchange, and maps every stamp it prints (window bounds and the four
//! per-exchange stamps) into the server's TSC domain. The map is printed as a
//! `CLOCK,<json>` line before `PEER_DONE`; `run.py` moves it to
//! `peer-clock.json`. The process exits 3 when the map's error bound exceeds
//! `--max-error-ns`, after printing everything.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::Parser;
use hf_tsc_sync::{ClockMap, DEFAULT_MAX_ERROR_NS};
use resource_efficiency_exchange::{NONCE, WORDS, columns, data_lines, expected, pack_row, row};

#[derive(Debug, Parser)]
#[command(name = "peer-host", about)]
struct Cli {
    /// HP's Packet address.
    #[arg(long, default_value = "10.77.0.2:9400")]
    hp: String,
    #[arg(long, default_value_t = 10_000)]
    rounds: u64,
    #[arg(long, default_value_t = 1_000)]
    wait_us: u64,
    #[arg(long, default_value_t = 2)]
    seconds: u64,
    #[arg(long, default_value_t = 3)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 1)]
    trace: u64,
    /// `host:port` of `tsc-sync serve` on the server.
    #[arg(long)]
    clock: String,
    /// The server's TSC frequency, for the error bound in ns.
    #[arg(long)]
    server_tsc_hz: u64,
    #[arg(long, default_value_t = DEFAULT_MAX_ERROR_NS)]
    max_error_ns: u64,
}

/// Serialized TSC read, as the guest's `read_tsc_serialized`.
#[inline]
fn tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::{_mm_lfence, _rdtsc};
        _mm_lfence();
        let t = _rdtsc();
        _mm_lfence();
        t
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

fn send(stream: &mut TcpStream, words: &[u64]) -> io::Result<()> {
    let mut bytes = Vec::with_capacity(words.len() * 8);
    for w in words {
        bytes.extend_from_slice(&w.to_le_bytes());
    }
    stream.write_all(&bytes)
}

fn recv<const N: usize>(stream: &mut TcpStream) -> io::Result<[u64; N]> {
    let mut bytes = vec![0u8; N * 8];
    stream.read_exact(&mut bytes)?;
    Ok(core::array::from_fn(|i| {
        u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().unwrap())
    }))
}

struct Record {
    start: u64,
    end: u64,
    delay_start: u64,
    delay_end: u64,
    reply: [u64; WORDS],
}

fn run(cli: &Cli) -> io::Result<ExitCode> {
    let expected = expected(cli.rounds);
    let before = hf_tsc_sync::probe(&cli.clock)?;

    let mut stream = TcpStream::connect(&cli.hp)?;
    // One small write per message; Nagle would hold the nonce behind the
    // unacknowledged request.
    stream.set_nodelay(true)?;
    // An aborted trial removes the server without a FIN; fail instead of
    // blocking on a reply that will never come. Replies take milliseconds.
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;

    let mut records = Vec::with_capacity(100_000);
    let warm = Instant::now();
    let mut begin = 0;
    let end;
    let mut id = 0u64;
    let mut measured_start: Option<Instant> = None;
    loop {
        let measured = warm.elapsed() >= Duration::from_secs(cli.warmup_seconds);
        if measured && measured_start.is_none() {
            measured_start = Some(Instant::now());
            begin = tsc();
        }
        if measured_start.is_some_and(|t| t.elapsed() >= Duration::from_secs(cli.seconds)) {
            end = tsc();
            break;
        }
        let a = tsc();
        send(&mut stream, &[id, cli.rounds, cli.trace])?;
        let ack = recv::<1>(&mut stream)?;
        if ack[0] != id {
            return Err(io::Error::other(format!(
                "acknowledgement {} for request {id}",
                ack[0]
            )));
        }
        let delay_start = tsc();
        // Busy wait, as the guest's dedicated responder core does.
        let d = Instant::now();
        while d.elapsed() < Duration::from_micros(cli.wait_us) {
            std::hint::spin_loop();
        }
        let delay_end = tsc();
        send(&mut stream, &[id, NONCE])?;
        let reply = recv::<WORDS>(&mut stream)?;
        let b = tsc();
        if reply[0] != id {
            return Err(io::Error::other(format!(
                "reply {} for request {id}",
                reply[0]
            )));
        }
        for i in 0..8 {
            if reply[8 + i * 5 + 4] != expected[i] {
                return Err(io::Error::other(format!(
                    "BAD,{id},{i},{reply:?}: wrong output"
                )));
            }
        }
        if measured {
            if records.len() >= 1_000_000 {
                return Err(io::Error::other("record limit"));
            }
            records.push(Record {
                start: a,
                end: b,
                delay_start,
                delay_end,
                reply,
            });
        }
        id += 1;
    }
    send(&mut stream, &[u64::MAX, 0, 0])?;

    let after = hf_tsc_sync::probe(&cli.clock)?;
    let map = ClockMap::fit(before, after)?;
    let report = map.report(&cli.clock, cli.server_tsc_hz, cli.max_error_ns);
    let within_limit = report["within_limit"] == true;

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    writeln!(
        out,
        "WINDOW,{},{},{},{}",
        map.to_server(begin),
        map.to_server(end),
        records.len(),
        id
    )?;
    let columns = columns(cli.trace != 0);
    writeln!(out, "PACKED_HP,{columns},{}", records.len())?;
    let mut previous = vec![0u64; columns];
    let mut packed = Vec::new();
    for r in &records {
        let stamps = [r.start, r.end, r.delay_start, r.delay_end].map(|t| map.to_server(t));
        let row = row(stamps, &r.reply, cli.trace != 0);
        pack_row(&row, &mut previous, &mut packed);
        if packed.len() > 65_536 {
            for line in data_lines(&packed) {
                out.write_all(line.as_bytes())?;
            }
            packed.clear();
        }
    }
    for line in data_lines(&packed) {
        out.write_all(line.as_bytes())?;
    }
    writeln!(out, "PACKED_END")?;
    writeln!(out, "CLOCK,{report}")?;
    writeln!(out, "PEER_DONE")?;
    out.flush()?;

    if within_limit {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!(
            "[peer-host] clock error bound {} ns exceeds {} ns",
            report["max_error_ns"], cli.max_error_ns
        );
        Ok(ExitCode::from(3))
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("[peer-host] {e}");
            ExitCode::FAILURE
        }
    }
}
