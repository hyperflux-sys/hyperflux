//! Client-to-server TSC mapping for the colocation runner on a two-host
//! testbed.
//!
//! In a same-host run, the runner, its load generators, Fluxion and the guests
//! read one invariant TSC, so every TSC in a snapshot is directly comparable.
//! In a two-host run the runner and its load generators read the client
//! machine's TSC while Fluxion and the guests read the server's. The evaluator
//! compares client-stamped fields (request submit times, record emit times,
//! phase windows) against Fluxion's harvest and allocation records, so the
//! runner converts every client-stamped TSC into the server's TSC domain
//! before writing it. The protocol and the map live in the shared
//! `hf_tsc_sync` crate (`eval/common/tsc-sync`); this module adds what is
//! specific to the runner.

use std::fs;
use std::io;
use std::sync::{Arc, Mutex};

use hyperflux_common::telemetry::{WorkloadMetricSink, serialize_workload_metric_jsonl};

pub use hf_tsc_sync::{ClockMap, ClockSample, DEFAULT_MAX_ERROR_NS, probe, serve};

use crate::config::{LcPattern, WorkloadKind};
use crate::orchestrator::write_phase_windows;
use crate::snapshot::SnapshotPaths;
use crate::workloads::deferred_metrics::MetricRecords;

/// One driver's unwritten records, and whether it stamps their `submit_tsc`.
pub(crate) type Retained = (bool, Arc<Mutex<MetricRecords>>);

/// Two-host clock configuration supplied by the runner's CLI.
#[derive(Debug, Clone)]
pub struct ServerClockConfig {
    /// `host:port` of the server's `tsc-sync serve` responder. Use the
    /// management network, not the experiment NIC.
    pub endpoint: String,
    /// The server's calibrated TSC frequency, as Fluxion reports it.
    pub server_tsc_hz: u64,
    pub max_error_ns: u64,
}

/// Whether a workload's `submit_tsc` is stamped by the load generator.
/// `rdtsc_at_emit` is always load-generator-stamped; the guest-stamped
/// fields (`exec_*`, `reply_tsc`, and the remaining `submit_tsc` cases)
/// already use the server's TSC.
pub fn submit_tsc_is_client_stamped(workload: &WorkloadKind, lc_pattern: LcPattern) -> bool {
    match workload {
        // Pattern B's submit_tsc is the guest's enqueue time.
        WorkloadKind::LcMicroservice { .. } => lc_pattern != LcPattern::B,
        // The guest echoes the driver's submit TSC (tpch_lc) or the driver
        // stamps it (memcached, x264).
        WorkloadKind::TpchLc { .. }
        | WorkloadKind::MemcachedLc { .. }
        | WorkloadKind::X264Be { .. } => true,
        // The continuous TPC-H guest stamps its own submit TSC; webserver and
        // the adversarial donor emit no workload metrics.
        WorkloadKind::TpchContinuous { .. }
        | WorkloadKind::WebserverLc { .. }
        | WorkloadKind::AdversarialDonor { .. } => false,
    }
}

/// Two-host only. Take the second clock anchor now that every driver has
/// returned, map the client-stamped TSCs (retained workload metrics, phase
/// windows) into the server's domain, write them, and record the map in
/// `raw/client-clock.json`. An anchor whose error bound exceeds the
/// configured limit fails the run after the evidence is written.
pub(crate) fn rebase(
    config: &ServerClockConfig,
    before: ClockSample,
    paths: &SnapshotPaths,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    retained: &[Retained],
    phase_zero_tsc: u64,
    phase_windows: &mut [eval_snapshots::PhaseWindow],
) -> io::Result<ClockMap> {
    let map = match probe(&config.endpoint).and_then(|after| ClockMap::fit(before, after)) {
        Ok(map) => map,
        Err(e) => {
            // Keep the unmapped records for diagnosis; the run is incomplete.
            write_unmapped_metrics(paths, retained)?;
            return Err(io::Error::other(format!(
                "server clock map failed after drivers: {e}; client-clock metrics kept in raw/telemetry.client-clock.jsonl"
            )));
        }
    };

    let mut rebased_records = 0usize;
    for (submit_client, records) in retained {
        let records = std::mem::take(
            &mut *records
                .lock()
                .map_err(|_| io::Error::other("retained metric buffer poisoned"))?,
        );
        let Some(sink) = sink.as_ref() else {
            continue;
        };
        for (emit_tsc, mut metric) in records {
            // Zero means "not stamped"; it stays zero.
            if *submit_client && metric.submit_tsc != 0 {
                metric.submit_tsc = map.to_server(metric.submit_tsc);
            }
            sink.emit_metric(map.to_server(emit_tsc), &metric)?;
            rebased_records += 1;
        }
    }
    for window in phase_windows.iter_mut() {
        window.start_tsc = map.to_server(window.start_tsc);
        window.end_tsc = map.to_server(window.end_tsc);
    }
    write_phase_windows(paths, map.to_server(phase_zero_tsc), phase_windows)?;

    let max_error_ns = map.max_error_ns(config.server_tsc_hz);
    let within_limit = max_error_ns <= config.max_error_ns;
    let mut report = map.report(&config.endpoint, config.server_tsc_hz, config.max_error_ns);
    report["rebased_workload_metrics"] = serde_json::json!(rebased_records);
    report["rebased"] = serde_json::json!([
        "raw/telemetry.jsonl workload_metric rdtsc_at_emit",
        "raw/telemetry.jsonl workload_metric submit_tsc where the load generator stamps it",
        "raw/phase_windows.json and manifest phase_windows",
        "manifest start_tsc",
    ]);
    report["client_clock_domain"] = serde_json::json!([
        "driver-private outputs such as memcached/, tpch-lc/, x264/, raw/lc-driver-summary-*.json",
    ]);
    let raw_dir = paths.root.join("raw");
    fs::create_dir_all(&raw_dir)?;
    fs::write(
        raw_dir.join("client-clock.json"),
        serde_json::to_vec_pretty(&report).map_err(io::Error::other)?,
    )?;
    eprintln!(
        "[scenarios] client clock mapped to server: rate_ratio={:.9} max_error_ns={} records={}",
        map.rate_ratio(),
        max_error_ns,
        rebased_records
    );
    if !within_limit {
        return Err(io::Error::other(format!(
            "client/server clock error bound {max_error_ns} ns exceeds the {} ns limit; see raw/client-clock.json",
            config.max_error_ns
        )));
    }
    Ok(map)
}

fn write_unmapped_metrics(paths: &SnapshotPaths, retained: &[Retained]) -> io::Result<()> {
    let mut out = String::new();
    for (_, records) in retained {
        let records = records
            .lock()
            .map_err(|_| io::Error::other("retained metric buffer poisoned"))?;
        for (emit_tsc, metric) in records.iter() {
            serialize_workload_metric_jsonl(metric, *emit_tsc, &mut out);
            out.push('\n');
        }
    }
    let raw_dir = paths.root.join("raw");
    fs::create_dir_all(&raw_dir)?;
    fs::write(raw_dir.join("telemetry.client-clock.jsonl"), out)?;
    Ok(())
}

pub(crate) fn testbed_manifest_entry(
    config: &ServerClockConfig,
    map: &ClockMap,
) -> serde_json::Value {
    let client_host = fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|name| name.trim().to_string())
        .unwrap_or_default();
    serde_json::json!({
        "topology": "two-host",
        "client_host": client_host,
        "server_clock_endpoint": config.endpoint,
        "server_tsc_hz": config.server_tsc_hz,
        "note": "host_topology, kernel_version and kflux_version describe the client host; TSC fields are in the server's domain (raw/client-clock.json)",
        "clock_rate_ratio": map.rate_ratio(),
        "clock_max_error_ns": map.max_error_ns(config.server_tsc_hz),
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use hyperflux_common::telemetry::WorkloadMetric;

    use super::*;

    #[derive(Default)]
    struct RecordedMetrics(Mutex<Vec<(u64, WorkloadMetric)>>);

    impl WorkloadMetricSink for RecordedMetrics {
        fn emit_metric(&self, timestamp: u64, metric: &WorkloadMetric) -> std::io::Result<()> {
            let copy = WorkloadMetric {
                target: metric.target.clone(),
                query_id: metric.query_id,
                rtt_ns: metric.rtt_ns,
                submit_tsc: metric.submit_tsc,
                exec_start_tsc: metric.exec_start_tsc,
                exec_end_tsc: metric.exec_end_tsc,
                reply_tsc: metric.reply_tsc,
            };
            self.0.lock().unwrap().push((timestamp, copy));
            Ok(())
        }
    }

    fn client_metric(submit_tsc: u64) -> WorkloadMetric {
        WorkloadMetric {
            target: "lc".into(),
            query_id: 1,
            rtt_ns: 5_000,
            submit_tsc,
            exec_start_tsc: 77,
            exec_end_tsc: 88,
            reply_tsc: 99,
        }
    }

    /// Same host on both ends, so the fitted map is near identity: the test
    /// checks which fields move, that guest stamps and unset submits do not,
    /// and that the evidence files are written.
    #[test]
    fn client_clock_rebase_maps_client_stamps_and_records_evidence() {
        let probe_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let endpoint = probe_socket.local_addr().unwrap().to_string();
        drop(probe_socket);
        let bind = endpoint.clone();
        std::thread::spawn(move || serve(&bind));
        std::thread::sleep(Duration::from_millis(50));

        let root = std::env::temp_dir().join(format!(
            "hf-client-clock-rebase-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(root.join("raw")).unwrap();
        let telemetry_path = root.join("raw").join("telemetry.jsonl");
        let paths = SnapshotPaths {
            root: root.clone(),
            sink: Arc::new(hyperflux_common::telemetry::JsonlSink::open(&telemetry_path).unwrap()),
            telemetry_path,
        };
        let config = ServerClockConfig {
            endpoint,
            server_tsc_hz: 2_000_000_000,
            max_error_ns: 10_000_000,
        };

        let before = probe(&config.endpoint).unwrap();
        let t0 = before.client_tsc;
        let client_stamped = Arc::new(Mutex::new(vec![
            (t0 + 1_000, client_metric(t0 + 500)),
            (t0 + 2_000, client_metric(0)),
        ]));
        let guest_stamped = Arc::new(Mutex::new(vec![(t0 + 3_000, client_metric(t0 + 600))]));
        let retained = vec![(true, client_stamped), (false, guest_stamped)];
        let mut windows = vec![eval_snapshots::PhaseWindow {
            name: "measured".into(),
            measured: true,
            lc_pressure: true,
            lc_rate_qps: Some(10.0),
            start_offset_ns: 0,
            end_offset_ns: 1_000,
            start_tsc: t0 + 10,
            end_tsc: t0 + 2_010,
        }];
        std::thread::sleep(Duration::from_millis(50));

        let sink = Arc::new(RecordedMetrics::default());
        let map = rebase(
            &config,
            before,
            &paths,
            Some(sink.clone() as Arc<dyn WorkloadMetricSink>),
            &retained,
            t0,
            &mut windows,
        )
        .unwrap();

        let emitted = sink.0.lock().unwrap();
        assert_eq!(emitted.len(), 3);
        assert_eq!(emitted[0].0, map.to_server(t0 + 1_000));
        assert_eq!(emitted[0].1.submit_tsc, map.to_server(t0 + 500));
        assert_eq!(emitted[1].1.submit_tsc, 0, "unset submit stays unset");
        assert_eq!(emitted[2].0, map.to_server(t0 + 3_000));
        assert_eq!(
            emitted[2].1.submit_tsc,
            t0 + 600,
            "guest-stamped submit is not mapped"
        );
        assert_eq!(
            (emitted[0].1.exec_start_tsc, emitted[0].1.reply_tsc),
            (77, 99),
            "guest stamps are not mapped"
        );
        assert_eq!(windows[0].start_tsc, map.to_server(t0 + 10));
        assert_eq!(windows[0].end_tsc, map.to_server(t0 + 2_010));

        let report: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join("raw/client-clock.json")).unwrap()).unwrap();
        assert_eq!(report["rebased_workload_metrics"], 3);
        assert_eq!(report["within_limit"], true);
        let phases: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join("raw/phase_windows.json")).unwrap())
                .unwrap();
        assert_eq!(phases["phase_zero_tsc"], map.to_server(t0));
        assert_eq!(phases["phases"][0]["start_tsc"], map.to_server(t0 + 10));
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn submit_stamp_ownership_follows_workload() {
        let tpch = WorkloadKind::TpchContinuous {
            mode: Default::default(),
            queries: Vec::new(),
            sf: 0.01,
            dataset_dir_override: None,
        };
        assert!(!submit_tsc_is_client_stamped(&tpch, LcPattern::A));
    }
}
