use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use eval_memcached::{DriverConfig, RatePhase, run_measured, warmup};
use hyperflux_vmm::AttachedDirSpec;
use memcached_common::DEFAULT_PORT;
use memcached_common::workload::WorkloadProfile;

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::{LoadShape, MemcachedProfile, VmConfig, WorkloadKind};

pub struct MemcachedWorkload {
    profile: MemcachedProfile,
    keyspace: u64,
    value_bytes: usize,
    cache_mb: usize,
    load: LoadShape,
    driver_concurrency: u32,
    pipeline_window_per_connection: u32,
    warmup_ops: u64,
    seed: u64,
    elf_path: Option<PathBuf>,
    config_dir: Option<PathBuf>,
}

impl MemcachedWorkload {
    pub fn from_vm(vm: &VmConfig) -> Result<Self, WorkloadError> {
        let WorkloadKind::MemcachedLc {
            profile,
            keyspace,
            value_bytes,
            cache_mb,
            load,
            driver_concurrency,
            pipeline_window_per_connection,
            warmup_ops,
            seed,
        } = &vm.workload
        else {
            return Err(WorkloadError::Other(
                "MemcachedWorkload::from_vm called for non-memcached VM".into(),
            ));
        };
        Ok(Self {
            profile: *profile,
            keyspace: *keyspace,
            value_bytes: *value_bytes,
            cache_mb: *cache_mb,
            load: load.clone(),
            driver_concurrency: *driver_concurrency,
            pipeline_window_per_connection: *pipeline_window_per_connection,
            warmup_ops: *warmup_ops,
            seed: *seed,
            elf_path: find_memcached_elf(),
            config_dir: None,
        })
    }

    fn driver_config(&self, ctx: &WorkloadContext) -> DriverConfig {
        let addr = format!("{}:{}", ctx.network_target_host, DEFAULT_PORT);
        DriverConfig {
            addr,
            profile: to_driver_profile(self.profile),
            keyspace: self.keyspace,
            value_bytes: self.value_bytes,
            cache_mb: self.cache_mb,
            connections: self.driver_concurrency as usize,
            pipeline_window: self.pipeline_window_per_connection as usize,
            rate_rps: fallback_rate(&self.load),
            rate_phases: rate_phases_from_ctx(ctx),
            duration: ctx.duration,
            warmup_ops: self.warmup_ops,
            seed: self.seed,
            backend_label: "hyperflux".to_string(),
            out_dir: ctx.snapshot_dir.join("memcached"),
        }
    }
}

impl Drop for MemcachedWorkload {
    fn drop(&mut self) {
        if let Some(dir) = self.config_dir.take() {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

impl Workload for MemcachedWorkload {
    fn kind(&self) -> &'static str {
        "memcached_lc"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        self.elf_path.clone()
    }

    fn attached_dirs(
        &mut self,
        ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        if self.elf_path.is_none() {
            return Ok(Vec::new());
        }
        let dir = std::env::temp_dir().join(format!(
            "hyperflux-memcached-{}-{}",
            std::process::id(),
            ctx.scenario_vm_id
        ));
        fs::create_dir_all(&dir)?;
        fs::write(
            dir.join("run.cfg"),
            format!(
                "cache_mb={}\nshards={}\nbuckets_per_shard={}\n",
                self.cache_mb,
                self.driver_concurrency.max(1),
                4096
            ),
        )?;
        self.config_dir = Some(dir.clone());
        Ok(vec![AttachedDirSpec {
            label: "config".into(),
            host_path: dir,
        }])
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        if ctx.vm_id.is_none() {
            ctx.mark_ready();
            let Some(anchor) = ctx.wait_for_phase_start() else {
                return Ok(());
            };
            let deadline = anchor.instant + ctx.duration;
            while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(50));
            }
            return Ok(());
        }

        let cfg = self.driver_config(ctx);
        warmup(&cfg).map_err(WorkloadError::Other)?;
        ctx.mark_ready();
        let Some(_anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let summary = run_measured(
            &cfg,
            ctx.telemetry_sink.clone(),
            Some(Arc::clone(&ctx.stop_flag)),
        )
        .map_err(WorkloadError::Other)?;
        eprintln!(
            "[memcached] vm={} complete: ops={} throughput={:.2}ops/s p99={}ns errors={}",
            ctx.scenario_vm_id,
            summary.total_ops,
            summary.throughput_ops_s,
            summary.p99_ns,
            summary.errors
        );
        Ok(())
    }
}

fn find_memcached_elf() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("MEMCACHED_HYPERFLUX_PATH") {
        let pb = PathBuf::from(&p);
        if pb.exists() {
            return Some(pb);
        }
        eprintln!(
            "[memcached] WARNING: MEMCACHED_HYPERFLUX_PATH={} not found on disk",
            p
        );
    }
    let candidate = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux");
    candidate.exists().then_some(candidate)
}

fn to_driver_profile(profile: MemcachedProfile) -> WorkloadProfile {
    match profile {
        MemcachedProfile::YcsbA => WorkloadProfile::YcsbA,
        MemcachedProfile::YcsbB => WorkloadProfile::YcsbB,
        MemcachedProfile::YcsbC => WorkloadProfile::YcsbC,
    }
}

fn fallback_rate(load: &LoadShape) -> f64 {
    match load {
        LoadShape::Poisson { mean_qps, .. } => *mean_qps,
        LoadShape::StepFunction { rate_high_qps, .. } => *rate_high_qps,
        LoadShape::PhasedStepFunction { phases, .. } => phases
            .iter()
            .find(|phase| phase.measured && phase.lc_pressure)
            .or_else(|| phases.iter().find(|phase| phase.measured))
            .map(|phase| phase.rate_qps)
            .unwrap_or(1.0),
    }
}

fn rate_phases_from_ctx(ctx: &WorkloadContext) -> Vec<RatePhase> {
    ctx.phase_plan
        .phases
        .iter()
        .filter_map(|phase| {
            let duration_ns = phase.end_offset_ns.checked_sub(phase.start_offset_ns)?;
            let rate = phase.lc_rate_qps?;
            Some(RatePhase {
                name: phase.name.clone(),
                duration: Duration::from_nanos(duration_ns),
                rate_rps: rate,
                measured: phase.measured,
            })
        })
        .collect()
}
