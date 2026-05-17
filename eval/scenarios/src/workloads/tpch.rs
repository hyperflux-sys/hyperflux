//! TPC-H continuous (Mode B) workload adapter.
//!
//! Implements [`Workload`] for the `tpch_continuous` scenario VM slot.
//!
//! ## Design: daemon-owned VM
//!
//! Originally this adapter bypassed the Fluxion daemon and called
//! [`hyperflux_vmm::Vm::new`] directly, because `ApiCommand::Boot` had
//! no `attached_dirs` field.  The daemon protocol was later extended to
//! carry `attached_dirs` on Boot, so this adapter now follows the
//! same daemon-Create → daemon-Boot path as the LC and adversarial
//! adapters.  One host process hosts at most one KVM reactor (the
//! daemon's); mixing a daemon VM with a standalone library VM is no
//! longer possible, which was the root cause of an earlier end-to-end hang.
//!
//! ## Q1+Q6 handling — Q1 only
//!
//! The canonical scenario config lists `queries: ["q1", "q6"]` for the
//! BE slot.  This adapter runs **Q1 only**.  Q6 parallel execution is
//! deferred to a future enhancement.  If the config contains more than
//! one query, a warning is logged.
//!
//! ## Run loop (schema v2)
//!
//! Single boot, single drain. The host is now in control of when the
//! guest stops:
//!
//! 1. [`TpchWorkload::attached_dirs`] exposes only the dataset dir.
//!    The selected guest binary runs forever (no `run.cfg`). The default
//!    `partition_scan` mode emits partition-scan metrics; `query_barrier`
//!    preserves full-query partition+merge semantics.
//! 2. Daemon boots the guest; the guest's listener binds 9093 at boot
//!    and blocks on `accept()`.
//! 3. [`TpchWorkload::run`] waits for the host-side stop signal
//!    (`ctx.stop_flag` or the scenario-duration budget), connects to
//!    the drain port, sends the 1-byte `STOP_DRAIN_OPCODE`, reads the
//!    drain packet (header + per-query metrics, schema_version=2), and
//!    emits `WorkloadMetric` rows.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::{WorkloadMetric as CommonWorkloadMetric, WorkloadMetricSink};
use hyperflux_vmm::AttachedDirSpec;
use tpch_dataset_gen::{DrainResult, read_drain};

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::{TpchContinuousMode, TpchQuery};

// ── Constants ─────────────────────────────────────────────────────────────────

/// TCP port on which `tpch_q1_continuous` opens its drain listener (bound
/// at boot, accept()-blocking until the host sends `STOP_DRAIN_OPCODE`).
const Q1_DRAIN_PORT: u16 = 9093;

/// Host→guest control opcode (drain protocol v2). Mirrors
/// `tpch_common::STOP_DRAIN_OPCODE` on the guest side; see
/// its documentation. Sent as a
/// 1-byte prefix on the drain TCP stream before the guest writes
/// `DrainHeader`.
const STOP_DRAIN_OPCODE: u8 = 0x01;

/// Host→guest acknowledgement after the full drain packet has been read.
///
/// Mirrors `tpch_common::DRAIN_ACK_OPCODE` without pulling the no_std guest
/// crate into the scenario runner. New Packet guests wait for this byte before
/// closing the TCP stream so large drains are not truncated by queued data.
const DRAIN_ACK_OPCODE: u8 = 0x02;

/// Per-record read timeout applied to the drain stream after connect.
const DRAIN_READ_TIMEOUT: Duration = Duration::from_secs(30);

// ── TpchWorkload ──────────────────────────────────────────────────────────────

/// TPC-H Mode B continuous workload adapter.
///
/// Daemon-owned: the orchestrator creates + boots the VM via
/// `ApiCommand::Create`/`ApiCommand::Boot`.  This adapter supplies the
/// guest ELF + `attached_dirs`, then drives the drain TCP interface
/// after boot.
pub struct TpchWorkload {
    /// Path to selected continuous guest ELF. `None` → skip gracefully.
    elf_path: Option<PathBuf>,
    /// Binary selected by scenario mode. Kept for diagnostics.
    binary_name: &'static str,
    /// Path to the TPC-H dataset directory. `None` → skip gracefully.
    dataset_dir: Option<PathBuf>,
}

impl TpchWorkload {
    /// Construct from scenario config fields.
    ///
    /// Called by [`crate::workloads::DefaultFactory`].  The `sf` field
    /// is accepted but not validated here — callers may pass it for
    /// future use.
    pub fn new(
        queries: &[TpchQuery],
        _sf: f64,
        dataset_dir_override: Option<PathBuf>,
        mode: TpchContinuousMode,
    ) -> Self {
        // Q1 only. Warn if more queries are configured.
        if queries.len() > 1 {
            eprintln!(
                "[tpch] WARNING: {} queries configured but only q1 will run; \
                 q6 is not supported by this adapter",
                queries.len()
            );
        }

        let binary_name = continuous_binary_name(mode);
        let elf_path = find_continuous_elf(binary_name);
        if elf_path.is_none() {
            eprintln!(
                "[tpch] WARNING: {} ELF not found; \
                 TPC-H workload will be skipped.\n\
                 Build with: cargo build -p tpch_q1 --bin {} \
                 --target x86_64-unknown-none --release",
                binary_name, binary_name
            );
        }

        let dataset_dir = dataset_dir_override
            .or_else(|| std::env::var("TPCH_DATASET_DIR").ok().map(PathBuf::from));
        if dataset_dir.is_none() {
            eprintln!(
                "[tpch] WARNING: no dataset directory available; \
                 TPC-H workload will be skipped.\n\
                 Set TPCH_DATASET_DIR env var or use dataset_dir_override in the scenario JSON."
            );
        }

        Self {
            elf_path,
            binary_name,
            dataset_dir,
        }
    }
}

impl Workload for TpchWorkload {
    fn kind(&self) -> &'static str {
        "tpch_continuous"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        // Skip boot unless BOTH the ELF and the dataset are present;
        // the guest can't run without either.
        if self.elf_path.is_some() && self.dataset_dir.is_some() {
            eprintln!("[tpch] selected guest binary: {}", self.binary_name);
            self.elf_path.clone()
        } else {
            None
        }
    }

    fn attached_dirs(
        &mut self,
        _ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        let Some(dataset_dir) = self.dataset_dir.clone() else {
            return Err(WorkloadError::Other(format!(
                "TPC-H workload '{}' requires dataset_dir_override or TPCH_DATASET_DIR when the VM is booted",
                self.binary_name
            )));
        };

        // The guest binary runs forever and stops on
        // STOP_DRAIN_OPCODE — no more `run.cfg`, so no `config` dir.
        Ok(vec![AttachedDirSpec {
            label: "data".into(),
            host_path: dataset_dir,
        }])
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        ctx.mark_ready();
        // Orchestrator skipped VM creation (no ELF or no dataset).
        if ctx.vm_id.is_none() {
            return drain_idle(ctx);
        }
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };

        // Schema v2: the guest listener binds 9093 at boot and
        // blocks on accept() for the entire scenario. Host owns the
        // stop decision: the orchestrator raises `ctx.stop_flag` after the
        // measured window and after any post-run drain-capacity guard has run.
        // Only then do we connect, send a 1-byte STOP_DRAIN_OPCODE, and read
        // the drain packet.
        //
        // `ctx.duration + grace` is the upper bound on "how long the
        // host has to issue Stop"; the guest itself does not have a
        // deadline. Grace covers orchestrator shutdown + drain RTT.
        let stop_grace = Duration::from_secs(30);
        let run_deadline = anchor.instant + ctx.duration;
        let connect_deadline = run_deadline + stop_grace;
        let deadline = run_deadline + Duration::from_secs(45);

        let drain_result = match connect_when_stop(
            &ctx.stop_flag,
            run_deadline,
            connect_deadline,
            &ctx.network_target_host,
        ) {
            Some(mut stream) => {
                stream.set_read_timeout(Some(DRAIN_READ_TIMEOUT)).ok();

                // v2 control plane: send stop opcode BEFORE reading the
                // drain header. The guest listener recv_exact's 1 byte,
                // sets its internal `stop_flag`, hands the stream to
                // worker_0, which then writes the DrainHeader (schema=2)
                // and per-query metrics.
                use std::io::Write;
                if let Err(e) = stream.write_all(&[STOP_DRAIN_OPCODE]) {
                    let msg = format!(
                        "vm={} failed to send STOP_DRAIN_OPCODE: {}",
                        ctx.scenario_vm_id, e
                    );
                    eprintln!("[tpch] {msg}");
                    return Err(WorkloadError::Other(msg));
                }

                match read_drain(&mut stream) {
                    Ok(r) => {
                        if let Err(e) = stream.write_all(&[DRAIN_ACK_OPCODE]) {
                            eprintln!(
                                "[tpch] vm={} drain ack write failed after successful read: {}",
                                ctx.scenario_vm_id, e
                            );
                        }
                        r
                    }
                    Err(e) => {
                        let msg = format!("vm={} drain read error: {}", ctx.scenario_vm_id, e);
                        eprintln!("[tpch] {msg}");
                        return Err(WorkloadError::Other(msg));
                    }
                }
            }
            None => {
                let msg = format!(
                    "vm={} drain connect timed out (stop_flag={}, elapsed≈{:?})",
                    ctx.scenario_vm_id,
                    ctx.stop_flag.load(Ordering::Relaxed),
                    ctx.duration
                );
                eprintln!("[tpch] {msg}");
                return Err(WorkloadError::Other(msg));
            }
        };

        let n = drain_result.records.len() as u64;
        if let Some(sink) = ctx.telemetry_sink.as_ref() {
            emit_metrics(sink, &drain_result, "q1")?;
        }
        eprintln!("[tpch] vm={} complete: {} records", ctx.scenario_vm_id, n);

        // Honor the stop flag for any trailing time so the orchestrator's
        // deadline-driven shutdown sees a clean exit.
        while !ctx.stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Locate the `tpch_q1_continuous` guest ELF.
///
/// Search order:
/// 1. `TPCH_<NAME>_PATH` env var (uppercase, hyphens→underscores) —
///    e.g. `TPCH_Q1_CONTINUOUS_PATH` for `tpch_q1_continuous`.
/// 2. Compile-time path relative to this crate's `CARGO_MANIFEST_DIR`:
///    `../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/<name>`.
fn find_continuous_elf(name: &str) -> Option<PathBuf> {
    let env_key = format!("TPCH_{}_PATH", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&env_key) {
        let pb = PathBuf::from(&p);
        if pb.exists() {
            return Some(pb);
        }
        eprintln!("[tpch] WARNING: env {}={} not found on disk", env_key, p);
    }

    let candidate = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release")
        .join(name);
    if candidate.exists() {
        return Some(candidate);
    }

    None
}

fn continuous_binary_name(mode: TpchContinuousMode) -> &'static str {
    match mode {
        TpchContinuousMode::PartitionScan => "tpch_q1_continuous",
        TpchContinuousMode::QueryBarrier => "tpch_q1_continuous_query",
    }
}

/// Wait until the orchestrator raises `stop_flag`, then connect to the drain
/// port.
///
/// `connect_budget` is the upper bound on total wall time spent waiting
/// + connecting. Returns `None` if the budget elapses before a
/// connection is established.
fn connect_when_stop(
    stop_flag: &std::sync::atomic::AtomicBool,
    _duration_deadline: Instant,
    budget_deadline: Instant,
    host: &str,
) -> Option<std::net::TcpStream> {
    // Phase 1: wait for the orchestrator's stop signal. The orchestrator uses
    // the gap between the measured deadline and this flag to restore enough
    // executor capacity for post-run drains; connecting before that reopens a
    // listener-starvation race.
    let poll_tick = Duration::from_millis(50);
    while Instant::now() < budget_deadline {
        if stop_flag.load(Ordering::Relaxed) {
            break;
        }
        thread::sleep(poll_tick);
    }
    if !stop_flag.load(Ordering::Relaxed) {
        return None;
    }

    // Phase 2: connect to the guest listener. It has been up since ~boot
    // so this should succeed promptly; keep a generous retry window
    // within the remaining budget.
    let connect_tick = Duration::from_millis(200);
    loop {
        let now = Instant::now();
        if now >= budget_deadline {
            return None;
        }
        if let Some(stream) = connect_drain_to(host, Q1_DRAIN_PORT, connect_tick) {
            return Some(stream);
        }
    }
}

fn connect_drain_to(host: &str, port: u16, timeout: Duration) -> Option<std::net::TcpStream> {
    use std::net::SocketAddr;

    let addr: SocketAddr = format!("{host}:{port}").parse().ok()?;
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(stream) = std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(50)) {
            return Some(stream);
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// Idle wait when the orchestrator skipped VM creation (ELF or
/// dataset missing).  Matches the LC / NoopWorkload shutdown cadence.
fn drain_idle(ctx: &WorkloadContext) -> Result<(), WorkloadError> {
    let Some(anchor) = ctx.wait_for_phase_start() else {
        return Ok(());
    };
    let deadline = anchor.instant + ctx.duration;
    while !ctx.stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!(
        "[tpch] vm={} drained idle (no ELF or dataset)",
        ctx.scenario_vm_id
    );
    Ok(())
}

/// Emit one `WorkloadMetric` per drain record through the
/// orchestrator's shared [`WorkloadMetricSink`].
///
/// The on-disk bytes are byte-identical to the serde-backed format
/// emitted by the legacy `selfloop_driver` binary.
fn emit_metrics(
    sink: &Arc<dyn WorkloadMetricSink>,
    drain: &DrainResult,
    target: &str,
) -> Result<(), WorkloadError> {
    let host_anchor_tsc = read_host_tsc();
    let guest_anchor_tsc = drain
        .records
        .last()
        .map(|rec| rec.exec_end_tsc)
        .unwrap_or(0);

    for rec in &drain.records {
        let host_reply_tsc =
            host_anchor_tsc.saturating_sub(guest_anchor_tsc.saturating_sub(rec.exec_end_tsc));
        let metric = CommonWorkloadMetric {
            target: target.to_string(),
            query_id: rec.seq,
            rtt_ns: 0, // self-loop: no host round-trip
            submit_tsc: rec.submit_tsc,
            exec_start_tsc: rec.exec_start_tsc,
            exec_end_tsc: rec.exec_end_tsc,
            reply_tsc: rec.exec_end_tsc, // no reply phase; proxy with exec_end
        };
        sink.emit_metric(host_reply_tsc, &metric)
            .map_err(WorkloadError::Io)?;
    }
    Ok(())
}

/// Best-effort read of the host TSC. For continuous TPC-H, query records are
/// drained after the run, so `rdtsc_at_emit` is used as an estimated host-domain
/// completion timestamp anchored at the final drained guest TSC.
#[inline]
fn read_host_tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tpch_mode_selects_expected_guest_binary() {
        assert_eq!(
            continuous_binary_name(TpchContinuousMode::PartitionScan),
            "tpch_q1_continuous"
        );
        assert_eq!(
            continuous_binary_name(TpchContinuousMode::QueryBarrier),
            "tpch_q1_continuous_query"
        );
    }

    /// Host-side contract test: when the adapter "sends
    /// stop", the first byte on the wire is exactly `STOP_DRAIN_OPCODE`
    /// (= 0x01). No VM needed — binds a loopback listener and has a
    /// helper thread accept + read 1 byte.
    #[test]
    fn send_stop_opcode_wire() {
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};
        use std::sync::mpsc;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");

        let (tx, rx) = mpsc::channel::<u8>();
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().expect("accept");
            let mut buf = [0u8; 1];
            sock.read_exact(&mut buf).expect("read 1 byte");
            tx.send(buf[0]).expect("send");
        });

        let mut client = TcpStream::connect(addr).expect("connect");
        // Mirror of the adapter's run() path: write exactly the 1-byte
        // opcode on the drain stream before any other traffic.
        client
            .write_all(&[STOP_DRAIN_OPCODE])
            .expect("write opcode");
        drop(client);

        let got = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("recv opcode");
        assert_eq!(
            got, 0x01,
            "first wire byte must be STOP_DRAIN_OPCODE (0x01)"
        );

        server.join().expect("server joined");
    }
}
