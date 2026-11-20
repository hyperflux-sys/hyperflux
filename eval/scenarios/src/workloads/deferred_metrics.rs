//! Keep scenario telemetry storage out of request completion loops.

use std::io;
use std::sync::{Arc, Mutex};

use hyperflux_common::telemetry::{WorkloadMetric, WorkloadMetricSink};

use super::{Workload, WorkloadContext, WorkloadError};

/// Run a workload with its telemetry held in memory until it returns.
///
/// LC drivers emit one metric per completed request from their request
/// loops. Writing each one to the snapshot file there puts storage latency
/// and the sink's lock into the path whose latency is the measurement.
pub(crate) fn run_with_deferred_metrics(
    adapter: &mut dyn Workload,
    mut ctx: WorkloadContext,
) -> Result<(), WorkloadError> {
    let deferred = ctx
        .telemetry_sink
        .take()
        .map(|sink| Arc::new(DeferredMetrics::new(sink)));
    ctx.telemetry_sink = deferred
        .clone()
        .map(|sink| sink as Arc<dyn WorkloadMetricSink>);
    let result = adapter.run(&ctx);
    let stored = deferred.map_or(Ok(()), |sink| sink.finish());
    result?;
    stored.map_err(WorkloadError::Io)
}

struct DeferredMetrics {
    destination: Arc<dyn WorkloadMetricSink>,
    records: Mutex<Vec<(u64, WorkloadMetric)>>,
}

impl DeferredMetrics {
    fn new(destination: Arc<dyn WorkloadMetricSink>) -> Self {
        Self {
            destination,
            records: Mutex::new(Vec::new()),
        }
    }

    /// Called after the driver returns. Each timestamp remains the original
    /// completion observation, independent of when its bytes reach storage.
    /// A destination failure fails the workload; it is never silently dropped
    /// or retried, since a failing write may have partially reached the file.
    fn finish(&self) -> io::Result<()> {
        let records = std::mem::take(
            &mut *self
                .records
                .lock()
                .map_err(|_| io::Error::other("metric buffer poisoned"))?,
        );
        for (timestamp, metric) in records {
            self.destination.emit_metric(timestamp, &metric)?;
        }
        Ok(())
    }
}

impl WorkloadMetricSink for DeferredMetrics {
    fn emit_metric(&self, timestamp: u64, metric: &WorkloadMetric) -> io::Result<()> {
        let record = WorkloadMetric {
            target: metric.target.clone(),
            query_id: metric.query_id,
            rtt_ns: metric.rtt_ns,
            submit_tsc: metric.submit_tsc,
            exec_start_tsc: metric.exec_start_tsc,
            exec_end_tsc: metric.exec_end_tsc,
            reply_tsc: metric.reply_tsc,
        };
        self.records
            .lock()
            .map_err(|_| io::Error::other("metric buffer poisoned"))?
            .push((timestamp, record));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::telemetry::serialize_workload_metric_jsonl;

    #[derive(Default)]
    struct RecordingSink(Mutex<Vec<String>>);
    impl WorkloadMetricSink for RecordingSink {
        fn emit_metric(&self, timestamp: u64, metric: &WorkloadMetric) -> io::Result<()> {
            let mut line = String::new();
            serialize_workload_metric_jsonl(metric, timestamp, &mut line);
            self.0.lock().unwrap().push(line);
            Ok(())
        }
    }
    fn metric(id: u32) -> WorkloadMetric {
        WorkloadMetric {
            target: "memcached".into(),
            query_id: id,
            rtt_ns: 7,
            submit_tsc: 10,
            exec_start_tsc: 11,
            exec_end_tsc: 12,
            reply_tsc: 13,
        }
    }
    #[test]
    fn storage_waits_for_finish_and_preserves_complete_metrics() {
        let destination = Arc::new(RecordingSink::default());
        let deferred = Arc::new(DeferredMetrics::new(destination.clone()));
        for id in 1..=4 {
            let writer = deferred.clone();
            std::thread::spawn(move || {
                writer
                    .emit_metric(100 + u64::from(id), &metric(id))
                    .unwrap()
            })
            .join()
            .unwrap();
        }
        assert!(destination.0.lock().unwrap().is_empty());
        deferred.finish().unwrap();
        let expected: Vec<_> = (1..=4)
            .map(|id| {
                let mut line = String::new();
                serialize_workload_metric_jsonl(&metric(id), 100 + u64::from(id), &mut line);
                line
            })
            .collect();
        assert_eq!(*destination.0.lock().unwrap(), expected);
        deferred.finish().unwrap();
        assert_eq!(*destination.0.lock().unwrap(), expected);
    }
    #[test]
    fn a_workload_run_stores_its_metrics_only_after_it_returns() {
        struct EmitsOne(Arc<RecordingSink>);
        impl Workload for EmitsOne {
            fn kind(&self) -> &'static str {
                "test"
            }
            fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
                let sink = ctx.telemetry_sink.as_ref().expect("telemetry sink");
                sink.emit_metric(100, &metric(1))?;
                assert!(self.0.0.lock().unwrap().is_empty(), "stored inside the run");
                Ok(())
            }
        }
        let destination = Arc::new(RecordingSink::default());
        let ctx = WorkloadContext {
            actuation_mode: crate::config::ActuationMode::Kflux,
            duration: std::time::Duration::from_secs(1),
            lc_pattern: crate::config::LcPattern::A,
            network_target_host: "127.0.0.1".to_string(),
            phase_plan: crate::config::EffectivePhasePlan {
                total_duration_s: 1,
                phases: Vec::new(),
            },
            phase_start: crate::workloads::PhaseStart::released(std::time::Instant::now(), 0),
            phase_zero_instant: std::time::Instant::now(),
            phase_zero_tsc: 0,
            ready_notifier: None,
            role: crate::config::VmRole::LatencyCritical,
            scenario_vm_id: "lc".to_string(),
            snapshot_dir: std::path::PathBuf::new(),
            stop_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            telemetry_sink: Some(destination.clone() as Arc<dyn WorkloadMetricSink>),
            vm_id: Some(0),
        };
        run_with_deferred_metrics(&mut EmitsOne(destination.clone()), ctx).unwrap();
        assert_eq!(destination.0.lock().unwrap().len(), 1);
    }

    #[test]
    fn destination_failure_is_reported_after_collection() {
        struct FailingSink;
        impl WorkloadMetricSink for FailingSink {
            fn emit_metric(&self, _: u64, _: &WorkloadMetric) -> io::Result<()> {
                Err(io::Error::other("storage failed"))
            }
        }
        let deferred = DeferredMetrics::new(Arc::new(FailingSink));
        deferred.emit_metric(100, &metric(1)).unwrap();
        assert_eq!(deferred.finish().unwrap_err().to_string(), "storage failed");
    }
}
