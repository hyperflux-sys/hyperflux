//! Client-to-server TSC mapping for two-host testbeds.
//!
//! On one host, the load generators, Fluxion (or the VMM) and the guests read
//! one invariant TSC, so every TSC an experiment records is comparable. In a
//! two-host testbed (`eval/common/testbeds/`) the load generators read the
//! client machine's TSC while the hypervisor and the guests read the
//! server's. A client tool that records TSCs next to server-side ones maps
//! its own stamps into the server's domain before writing them.
//!
//! The mapping is linear, fitted from two probes against the server's
//! `tsc-sync serve` responder: one before the measured work and one after it.
//! Each probe keeps the exchange with the smallest round trip; half of that
//! round trip bounds the offset error. Both TSCs are invariant, so a straight
//! line between the two probes also absorbs their small frequency difference.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Request and reply sizes of the `tsc-sync` UDP protocol: a request carries
/// one little-endian sequence number; the reply echoes it followed by the
/// server's TSC at receipt.
pub const REQUEST_LEN: usize = 8;
pub const REPLY_LEN: usize = 16;

/// Exchanges per probe.
const PROBE_EXCHANGES: u32 = 2000;
/// Default bound on the offset error, beyond which a run is rejected.
pub const DEFAULT_MAX_ERROR_NS: u64 = 50_000;
/// Server/client TSC rate ratios outside `1 ± this` indicate a wrong peer or
/// a non-invariant TSC rather than oscillator drift.
const MAX_RATE_DEVIATION: f64 = 1e-3;
const EXCHANGE_TIMEOUT: Duration = Duration::from_millis(100);
/// How long the responder keeps polling after a request before it blocks
/// again. A probe's exchanges arrive back to back, so polling covers a whole
/// probe while the responder sleeps between runs.
const SERVE_POLL_WINDOW: Duration = Duration::from_millis(100);

/// One probe: the client TSC at the midpoint of the best exchange and the
/// server TSC it returned.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ClockSample {
    pub client_tsc: u64,
    pub server_tsc: u64,
    pub rtt_client_cycles: u64,
    pub exchanges: u32,
}

/// Linear map from client TSC to server TSC, anchored at two probes.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ClockMap {
    pub before: ClockSample,
    pub after: ClockSample,
}

impl ClockMap {
    pub fn fit(before: ClockSample, after: ClockSample) -> io::Result<Self> {
        if after.client_tsc <= before.client_tsc || after.server_tsc <= before.server_tsc {
            return Err(io::Error::other(format!(
                "clock probes are not increasing: before={before:?} after={after:?}"
            )));
        }
        let map = Self { before, after };
        let ratio = map.rate_ratio();
        if (ratio - 1.0).abs() > MAX_RATE_DEVIATION {
            return Err(io::Error::other(format!(
                "server/client TSC rate ratio {ratio:.9} is implausible; check that the \
                 clock endpoint is the server under test and both TSCs are invariant"
            )));
        }
        Ok(map)
    }

    /// Server cycles per client cycle between the two probes.
    pub fn rate_ratio(&self) -> f64 {
        (self.after.server_tsc - self.before.server_tsc) as f64
            / (self.after.client_tsc - self.before.client_tsc) as f64
    }

    /// Convert a client TSC into the server's TSC domain. Exact integer
    /// arithmetic; values outside the probes extrapolate along the line.
    pub fn to_server(&self, client_tsc: u64) -> u64 {
        let dc = i128::from(client_tsc) - i128::from(self.before.client_tsc);
        let ds = i128::from(self.after.server_tsc - self.before.server_tsc);
        let span = i128::from(self.after.client_tsc - self.before.client_tsc);
        let mapped = i128::from(self.before.server_tsc) + dc * ds / span;
        mapped.clamp(0, i128::from(u64::MAX)) as u64
    }

    /// Worst offset uncertainty of the two anchors, in server nanoseconds.
    pub fn max_error_ns(&self, server_tsc_hz: u64) -> u64 {
        let half_rtt = self
            .before
            .rtt_client_cycles
            .max(self.after.rtt_client_cycles)
            / 2;
        cycles_to_ns(half_rtt, server_tsc_hz)
    }

    /// The evidence record a client tool stores beside mapped data.
    pub fn report(
        &self,
        endpoint: &str,
        server_tsc_hz: u64,
        max_error_limit_ns: u64,
    ) -> serde_json::Value {
        let max_error_ns = self.max_error_ns(server_tsc_hz);
        serde_json::json!({
            "schema_version": 1,
            "server_endpoint": endpoint,
            "server_tsc_hz": server_tsc_hz,
            "map": self,
            "rate_ratio": self.rate_ratio(),
            "max_error_ns": max_error_ns,
            "max_error_limit_ns": max_error_limit_ns,
            "within_limit": max_error_ns <= max_error_limit_ns,
        })
    }
}

/// Measure one client/server TSC correspondence. Keeps the exchange with the
/// smallest round trip; lost or mismatched replies are skipped.
pub fn probe(endpoint: &str) -> io::Result<ClockSample> {
    let server = resolve(endpoint)?;
    let bind: SocketAddr = if server.is_ipv4() {
        "0.0.0.0:0".parse().unwrap()
    } else {
        "[::]:0".parse().unwrap()
    };
    let socket = UdpSocket::bind(bind)?;
    socket.connect(server)?;
    // Poll instead of sleeping in recv: a blocking wakeup adds tens of
    // microseconds of scheduler latency to every round trip, and the best
    // round trip bounds the mapping error.
    socket.set_nonblocking(true)?;

    let mut best: Option<(u64, u64, u64)> = None;
    let mut answered = 0u32;
    let mut reply = [0u8; REPLY_LEN];
    for seq in 0..u64::from(PROBE_EXCHANGES) {
        let sent_at = read_tsc();
        socket.send(&seq.to_le_bytes())?;
        let deadline = Instant::now() + EXCHANGE_TIMEOUT;
        let received = loop {
            match socket.recv(&mut reply) {
                Ok(REPLY_LEN) if reply[..8] == seq.to_le_bytes() => break Some(read_tsc()),
                // A late reply to an earlier exchange; keep waiting for ours.
                Ok(_) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        break None;
                    }
                    std::hint::spin_loop();
                }
                Err(e) => return Err(e),
            }
        };
        let Some(received_at) = received else {
            continue;
        };
        answered += 1;
        let rtt = received_at.saturating_sub(sent_at);
        let server_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
        if best.map_or(true, |(best_rtt, _, _)| rtt < best_rtt) {
            best = Some((rtt, sent_at + rtt / 2, server_tsc));
        }
    }
    let (rtt, client_tsc, server_tsc) = best.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!("no tsc-sync replies from {endpoint}; is `tsc-sync serve` running there?"),
        )
    })?;
    Ok(ClockSample {
        client_tsc,
        server_tsc,
        rtt_client_cycles: rtt,
        exchanges: answered,
    })
}

/// Answer `tsc-sync` probes forever. Blocks while idle; after each request
/// it polls for `SERVE_POLL_WINDOW` so the rest of a probe sees no wakeup
/// latency.
pub fn serve(bind: &str) -> io::Result<()> {
    let socket = UdpSocket::bind(resolve(bind)?)?;
    let mut request = [0u8; 64];
    let mut polling_until: Option<Instant> = None;
    loop {
        let received = match polling_until {
            Some(until) => match socket.recv_from(&mut request) {
                Ok(received) => Some(received),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if Instant::now() >= until {
                        socket.set_nonblocking(false)?;
                        polling_until = None;
                    } else {
                        std::hint::spin_loop();
                    }
                    None
                }
                Err(e) => return Err(e),
            },
            None => Some(socket.recv_from(&mut request)?),
        };
        let Some((len, peer)) = received else {
            continue;
        };
        let server_tsc = read_tsc();
        if polling_until.is_none() {
            socket.set_nonblocking(true)?;
        }
        polling_until = Some(Instant::now() + SERVE_POLL_WINDOW);
        if len != REQUEST_LEN {
            continue;
        }
        let mut reply = [0u8; REPLY_LEN];
        reply[..8].copy_from_slice(&request[..8]);
        reply[8..].copy_from_slice(&server_tsc.to_le_bytes());
        socket.send_to(&reply, peer)?;
    }
}

fn resolve(endpoint: &str) -> io::Result<SocketAddr> {
    endpoint.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{endpoint} did not resolve to an address"),
        )
    })
}

fn cycles_to_ns(cycles: u64, tsc_hz: u64) -> u64 {
    if tsc_hz == 0 {
        return u64::MAX;
    }
    (u128::from(cycles) * 1_000_000_000 / u128::from(tsc_hz)).min(u128::from(u64::MAX)) as u64
}

/// The client TSC the probes use. Callers that stamp their own records should
/// read the TSC the same way (`rdtsc`), so stamps and anchors share a clock.
#[inline]
pub fn read_tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(client_tsc: u64, server_tsc: u64, rtt: u64) -> ClockSample {
        ClockSample {
            client_tsc,
            server_tsc,
            rtt_client_cycles: rtt,
            exchanges: 1,
        }
    }

    #[test]
    fn map_applies_offset_and_rate() {
        // Server is 1_000_000 cycles ahead and runs 100 ppm fast.
        let map = ClockMap::fit(
            sample(10_000_000, 11_000_000, 40),
            sample(1_010_000_000, 1_011_100_000, 60),
        )
        .unwrap();
        assert_eq!(map.to_server(10_000_000), 11_000_000);
        assert_eq!(map.to_server(1_010_000_000), 1_011_100_000);
        assert_eq!(map.to_server(510_000_000), 511_050_000);
        // Extrapolates before the first probe.
        assert_eq!(map.to_server(0), 999_000);
        assert_eq!(map.max_error_ns(1_000_000_000), 30);
    }

    #[test]
    fn rejects_implausible_rate_and_reversed_probes() {
        assert!(ClockMap::fit(sample(0, 0, 1), sample(1_000, 2_000, 1)).is_err());
        assert!(ClockMap::fit(sample(1_000, 1_000, 1), sample(500, 2_000, 1)).is_err());
    }

    #[test]
    fn report_round_trips_the_map() {
        let map = ClockMap::fit(sample(100, 1_100, 40), sample(1_000_100, 1_001_100, 80)).unwrap();
        let report = map.report("server:1", 1_000_000_000, 30);
        assert_eq!(report["max_error_ns"], 40);
        assert_eq!(report["within_limit"], false);
        let parsed: ClockMap = serde_json::from_value(report["map"].clone()).unwrap();
        assert_eq!(parsed.to_server(500_100), map.to_server(500_100));
    }

    #[test]
    fn probe_round_trips_through_local_responder() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        drop(socket);
        let bind = addr.to_string();
        std::thread::spawn(move || serve(&bind));
        std::thread::sleep(Duration::from_millis(50));
        let first = probe(&addr.to_string()).unwrap();
        // Production probes bracket a whole run; a short gap keeps the
        // anchors' jitter well under the rate bound.
        std::thread::sleep(Duration::from_millis(50));
        let second = probe(&addr.to_string()).unwrap();
        assert!(first.exchanges > 0);
        // Same machine, same TSC: the map is close to identity.
        let map = ClockMap::fit(first, second).unwrap();
        let mid = first.client_tsc / 2 + second.client_tsc / 2;
        let error = map.to_server(mid).abs_diff(mid);
        assert!(error <= first.rtt_client_cycles.max(second.rtt_client_cycles));
    }
}
