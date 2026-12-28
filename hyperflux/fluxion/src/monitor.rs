//! Core usage for monitoring tools, readable while the dataplane works.
//!
//! The dataplane and the vCPU threads only add to counters. Control threads read
//! them, so a client that polls often costs the dataplane nothing. New and
//! destroyed VMs reach the readers through a channel, whose sender never waits.
//!
//! Every number is a total since the daemon or the VM started. A client keeps the
//! previous answer and subtracts, so clients do not disturb each other.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::time::Duration;

use hyperflux_common::metrics::tsc_to_ns;
use hyperflux_vmm::HostTscKHz;
use hyperflux_vmm::core_usage::CoreUsage;
use hyperflux_vmm::host_tsc::host_tsc_now_fence;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use serde::Serialize;
use uuid::Uuid;

use crate::control::ApiResponse;
use crate::managed_vm::{VmId, VmStatus};

/// Version of the `core_stats` answer. Raise it when a field changes its meaning
/// or goes away; new fields do not need it.
pub const CORE_STATS_SCHEMA_VERSION: u32 = 1;

/// Each power of two is split into this many buckets, so a bucket is at most
/// 1/16 wider than its lower end.
const SUB_BUCKETS: usize = 16;
const SUB_BITS: u32 = SUB_BUCKETS.ilog2();
/// Latencies from 2^36 ns, about a minute, share the last bucket.
const BUCKETS: usize = (36 - SUB_BITS as usize + 1) * SUB_BUCKETS;

/// A latency histogram with one writing thread and any number of readers.
pub struct LatencyHistogram {
    buckets: Box<[AtomicU64]>,
    sum_ns: AtomicU64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            buckets: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
            sum_ns: AtomicU64::new(0),
        }
    }
}

fn bucket_of(ns: u64) -> usize {
    if ns < SUB_BUCKETS as u64 {
        return ns as usize;
    }
    let exponent = ns.ilog2();
    let sub = (ns >> (exponent - SUB_BITS)) as usize % SUB_BUCKETS;
    (((exponent - SUB_BITS + 1) as usize) * SUB_BUCKETS + sub).min(BUCKETS - 1)
}

/// The largest latency that belongs to a bucket.
fn bucket_max_ns(bucket: usize) -> u64 {
    if bucket < SUB_BUCKETS {
        return bucket as u64;
    }
    let shift = bucket / SUB_BUCKETS - 1;
    ((((SUB_BUCKETS + bucket % SUB_BUCKETS) as u64) + 1) << shift) - 1
}

impl LatencyHistogram {
    /// Add one latency. Only [`MonitorWriter`] calls this: with a single writer, a
    /// load and a store are enough.
    fn record(&self, latency: Duration) {
        let ns = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
        let add = |counter: &AtomicU64, by: u64| {
            counter.store(
                counter.load(Ordering::Relaxed).wrapping_add(by),
                Ordering::Relaxed,
            );
        };
        add(&self.buckets[bucket_of(ns)], 1);
        add(&self.sum_ns, ns);
    }

    fn stats(&self) -> LatencyStats {
        let sum_ns = self.sum_ns.load(Ordering::Relaxed);
        let buckets: Vec<(u64, u64)> = self
            .buckets
            .iter()
            .enumerate()
            .map(|(bucket, count)| (bucket_max_ns(bucket), count.load(Ordering::Relaxed)))
            .filter(|&(_, count)| count > 0)
            .collect();
        LatencyStats {
            count: buckets.iter().map(|&(_, count)| count).sum(),
            sum_ns,
            buckets,
        }
    }
}

/// What a monitoring client may know about one VM.
pub struct MonitoredVm {
    pub id: VmId,
    pub uuid: Uuid,
    pub name: String,
    pub priority: VmPriorityClass,
    pub max_cores: usize,
    pub guaranteed_cores: usize,
    pub memory_mb: usize,
    pub status: Arc<PublishedStatus>,
    pub usage: Arc<CoreUsage>,
}

/// A VM's status where other threads can read it.
pub struct PublishedStatus(AtomicU8);

impl PublishedStatus {
    pub fn new(status: VmStatus) -> Self {
        Self(AtomicU8::new(status as u8))
    }

    pub fn set(&self, status: VmStatus) {
        self.0.store(status as u8, Ordering::Relaxed);
    }

    pub fn get(&self) -> VmStatus {
        const ALL: [VmStatus; 5] = [
            VmStatus::Created,
            VmStatus::BootPending,
            VmStatus::Running,
            VmStatus::Faulted,
            VmStatus::Stopped,
        ];
        let status = self.0.load(Ordering::Relaxed);
        ALL.into_iter()
            .find(|candidate| *candidate as u8 == status)
            .unwrap_or(VmStatus::Stopped)
    }
}

enum VmChange {
    Created(Arc<MonitoredVm>),
    Destroyed(VmId),
}

struct VmList {
    changes: mpsc::Receiver<VmChange>,
    vms: Vec<Arc<MonitoredVm>>,
}

/// Facts about the daemon that do not change while it runs.
pub struct MonitorConfig {
    pub daemon_uuid: Uuid,
    pub kflux: bool,
    pub control_core: usize,
    pub dataplane_core: usize,
    pub vm_cores: Vec<usize>,
    pub host_tsc_khz: HostTscKHz,
}

/// The side that control threads read.
pub struct Monitor {
    config: MonitorConfig,
    /// From asking one VM for a core until this daemon has given it to another VM.
    transfers: LatencyHistogram,
    /// From choosing a free core until this daemon has given it to a VM.
    wakes: LatencyHistogram,
    /// Locked by readers only, never by the dataplane.
    vms: Mutex<VmList>,
}

/// The dataplane's side. There is one, and it stays on the dataplane thread.
pub struct MonitorWriter {
    reader: Arc<Monitor>,
    changes: mpsc::Sender<VmChange>,
}

impl MonitorWriter {
    pub fn new(config: MonitorConfig) -> Self {
        let (changes, receiver) = mpsc::channel();
        Self {
            reader: Arc::new(Monitor {
                config,
                transfers: LatencyHistogram::default(),
                wakes: LatencyHistogram::default(),
                vms: Mutex::new(VmList {
                    changes: receiver,
                    vms: Vec::new(),
                }),
            }),
            changes,
        }
    }

    pub fn reader(&self) -> &Arc<Monitor> {
        &self.reader
    }

    /// A core went from one VM to another.
    pub fn transferred(&mut self, latency: Duration) {
        self.reader.transfers.record(latency);
    }

    /// A free core went to a vCPU.
    pub fn woke(&mut self, latency: Duration) {
        self.reader.wakes.record(latency);
    }

    pub fn vm_created(&self, vm: MonitoredVm) {
        let _ = self.changes.send(VmChange::Created(Arc::new(vm)));
    }

    pub fn vm_destroyed(&self, id: VmId) {
        let _ = self.changes.send(VmChange::Destroyed(id));
    }
}

impl Monitor {
    /// Apply the changes the dataplane has sent. A control thread calls this after
    /// each command, so they do not pile up in a daemon that nobody monitors.
    pub fn catch_up(&self) {
        drop(self.current_vms());
    }

    fn current_vms(&self) -> MutexGuard<'_, VmList> {
        let mut list = self
            .vms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while let Ok(change) = list.changes.try_recv() {
            match change {
                VmChange::Created(vm) => list.vms.push(vm),
                VmChange::Destroyed(id) => list.vms.retain(|vm| vm.id != id),
            }
        }
        list
    }

    /// Answer the `core_stats` command.
    pub fn core_stats(&self) -> ApiResponse {
        let vms = self.current_vms().vms.clone();
        let khz = self.config.host_tsc_khz.get();
        let stats = CoreStats {
            schema_version: CORE_STATS_SCHEMA_VERSION,
            daemon_uuid: self.config.daemon_uuid,
            backend: if self.config.kflux {
                "kflux"
            } else {
                "affinity"
            },
            control_core: self.config.control_core,
            dataplane_core: self.config.dataplane_core,
            vm_cores: &self.config.vm_cores,
            time_ns: tsc_to_ns(host_tsc_now_fence(), khz),
            vms: vms
                .iter()
                .map(|vm| VmCoreStats {
                    id: vm.id,
                    uuid: vm.uuid,
                    name: &vm.name,
                    status: vm.status.get(),
                    priority: vm.priority,
                    max_cores: vm.max_cores,
                    guaranteed_cores: vm.guaranteed_cores,
                    memory_mb: vm.memory_mb,
                    cores: vm
                        .usage
                        .samples()
                        .map(|(core, sample)| CoreStatsEntry {
                            core,
                            busy_ns: tsc_to_ns(sample.busy_cycles, khz),
                            grants: sample.grants,
                            running: sample.running,
                        })
                        .collect(),
                })
                .collect(),
            transfers: self.transfers.stats(),
            wakes: self.wakes.stats(),
        };
        ApiResponse::ok_with_data(
            format!("Core usage of {} VM(s)", stats.vms.len()),
            serde_json::to_value(&stats).unwrap_or_default(),
        )
    }
}

/// The `core_stats` answer. `hf_ctl::core_stats` has the client's copy.
#[derive(Serialize)]
struct CoreStats<'a> {
    schema_version: u32,
    daemon_uuid: Uuid,
    backend: &'static str,
    control_core: usize,
    dataplane_core: usize,
    vm_cores: &'a [usize],
    /// Host time of this answer. Only differences between answers have a meaning.
    time_ns: u64,
    vms: Vec<VmCoreStats<'a>>,
    transfers: LatencyStats,
    wakes: LatencyStats,
}

#[derive(Serialize)]
struct VmCoreStats<'a> {
    id: VmId,
    uuid: Uuid,
    name: &'a str,
    status: VmStatus,
    priority: VmPriorityClass,
    max_cores: usize,
    guaranteed_cores: usize,
    memory_mb: usize,
    /// Only cores this VM has run on.
    cores: Vec<CoreStatsEntry>,
}

#[derive(Serialize)]
struct CoreStatsEntry {
    core: usize,
    busy_ns: u64,
    grants: u64,
    running: bool,
}

#[derive(Serialize)]
struct LatencyStats {
    count: u64,
    sum_ns: u64,
    /// `[largest latency in the bucket, count]`, ascending, without empty ones.
    buckets: Vec<(u64, u64)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn writer() -> MonitorWriter {
        MonitorWriter::new(MonitorConfig {
            daemon_uuid: Uuid::new_v4(),
            kflux: false,
            control_core: 0,
            dataplane_core: 1,
            vm_cores: vec![2, 3],
            host_tsc_khz: HostTscKHz::new(2_000_000).expect("frequency"),
        })
    }

    fn vm(id: VmId) -> MonitoredVm {
        MonitoredVm {
            id,
            uuid: Uuid::new_v4(),
            name: format!("vm-{id}"),
            priority: VmPriorityClass::LatencyCritical,
            max_cores: 4,
            guaranteed_cores: 1,
            memory_mb: 64,
            status: Arc::new(PublishedStatus::new(VmStatus::Running)),
            usage: Arc::new(CoreUsage::new()),
        }
    }

    #[test]
    fn buckets_are_contiguous_and_narrow() {
        for bucket in 0..BUCKETS - 1 {
            let max = bucket_max_ns(bucket);
            assert_eq!(bucket_of(max), bucket);
            assert_eq!(bucket_of(max + 1), bucket + 1);
        }
        for ns in [100, 1_000, 48_123, 7_654_321] {
            let max = bucket_max_ns(bucket_of(ns));
            assert!(max >= ns && (max - ns) as f64 <= ns as f64 / 16.0);
        }
        assert_eq!(bucket_of(u64::MAX), BUCKETS - 1);
    }

    #[test]
    fn a_status_survives_publishing() {
        for status in [
            VmStatus::Created,
            VmStatus::BootPending,
            VmStatus::Running,
            VmStatus::Faulted,
            VmStatus::Stopped,
        ] {
            assert_eq!(PublishedStatus::new(status).get(), status);
        }
    }

    #[test]
    fn vms_appear_and_disappear() {
        let writer = writer();
        writer.vm_created(vm(0));
        writer.vm_created(vm(1));
        writer.vm_destroyed(0);
        let names: Vec<_> = writer
            .reader()
            .current_vms()
            .vms
            .iter()
            .map(|vm| vm.name.clone())
            .collect();
        assert_eq!(names, ["vm-1"]);
    }

    /// `hf-ctl` has its own copy of these types, because it does not depend on the
    /// daemon. This keeps the two alike.
    #[test]
    fn the_client_understands_the_answer() {
        let mut writer = writer();
        writer.vm_created(vm(7));
        writer.transferred(Duration::from_micros(40));
        writer.transferred(Duration::from_micros(60));
        let answer = serde_json::to_string(&writer.reader().core_stats()).expect("serialize");

        let stats = hf_ctl::core_stats::CoreStats::parse(&answer).expect("parse");
        assert_eq!(stats.schema_version, CORE_STATS_SCHEMA_VERSION);
        assert_eq!(stats.vm_cores, [2, 3]);
        assert_eq!(stats.vms[0].name, "vm-7");
        assert_eq!(stats.vms[0].priority, "latency_critical");
        assert_eq!(stats.vms[0].status, "running");
        assert_eq!(stats.transfers.count, 2);
        assert_eq!(stats.transfers.sum_ns, 100_000);
        assert_eq!(stats.transfers.buckets.len(), 2);
        assert_eq!(stats.wakes.count, 0);
    }
}
