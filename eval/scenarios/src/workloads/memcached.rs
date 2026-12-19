use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use eval_memcached::{DriverConfig, RatePhase, prepare_measured, run_prepared, warmup};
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
        let attached_dirs = explicit_attached_dirs_from_vm(vm);
        validate_cache_mb_matches_run_cfg(vm, *cache_mb, &attached_dirs)?;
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
            local_port_base: None,
            pipeline_window: self.pipeline_window_per_connection as usize,
            rate_rps: fallback_rate(&self.load),
            rate_phases: rate_phases_from_ctx(ctx),
            duration: ctx.duration,
            warmup_ops: self.warmup_ops,
            seed: self.seed,
            backend_label: "hyperflux".to_string(),
            out_dir: ctx.snapshot_dir.join("memcached"),
            server_tsc_khz: ctx.server_tsc_khz.or_else(|| {
                hyperflux_vmm::calibrated_host_tsc_khz()
                    .ok()
                    .map(|khz| khz.get())
            }),
        }
    }
}

impl Workload for MemcachedWorkload {
    fn kind(&self) -> &'static str {
        "memcached_lc"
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
        if let Err(error) = warmup(&cfg) {
            eprintln!(
                "[memcached] vm={} warmup failed against {}: {}",
                ctx.scenario_vm_id, cfg.addr, error
            );
            return Err(WorkloadError::Other(error));
        }
        let prepared = prepare_measured(&cfg).map_err(WorkloadError::Other)?;
        ctx.mark_ready();
        let Some(_anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let summary = run_prepared(
            prepared,
            ctx.telemetry_sink.clone(),
            Some(Arc::clone(&ctx.stop_flag)),
        )
        .map_err(WorkloadError::Other)?;
        eprintln!(
            "[memcached] vm={} complete: ops={} offered_ops={} goodput={:.3}% schedule_adherence={:.3}% latency_valid={} throughput={:.2}ops/s p99={}ns errors={}",
            ctx.scenario_vm_id,
            summary.total_ops,
            summary.offered_ops,
            summary.goodput_pct,
            summary.schedule_adherence_pct,
            summary.latency_valid,
            summary.throughput_ops_s,
            summary.p99_ns,
            summary.errors
        );
        Ok(())
    }
}

fn explicit_attached_dirs_from_vm(vm: &VmConfig) -> Vec<AttachedDirSpec> {
    vm.attached_dirs
        .iter()
        .map(|dir| AttachedDirSpec {
            label: dir.label.clone(),
            host_path: resolve_repo_path(&dir.host_path),
        })
        .collect()
}

fn cache_mb_from_attached_dirs(attached_dirs: &[AttachedDirSpec]) -> Option<usize> {
    let config_dir = attached_dirs.iter().find(|dir| dir.label == "config")?;
    let run_cfg = config_dir.host_path.join("run.cfg");
    cache_mb_from_run_cfg(&run_cfg)
}

fn validate_cache_mb_matches_run_cfg(
    vm: &VmConfig,
    cache_mb: usize,
    attached_dirs: &[AttachedDirSpec],
) -> Result<(), WorkloadError> {
    let Some(config_dir) = attached_dirs.iter().find(|dir| dir.label == "config") else {
        return Ok(());
    };
    let run_cfg = config_dir.host_path.join("run.cfg");
    let Some(server_cache_mb) = cache_mb_from_attached_dirs(attached_dirs) else {
        return Ok(());
    };
    if cache_mb != server_cache_mb {
        return Err(WorkloadError::Other(format!(
            "memcached VM '{}' cache_mb={} but {} has cache_mb={}",
            vm.id,
            cache_mb,
            run_cfg.display(),
            server_cache_mb
        )));
    }
    Ok(())
}

fn cache_mb_from_run_cfg(path: &Path) -> Option<usize> {
    let bytes = fs::read(path).ok()?;
    let text = core::str::from_utf8(&bytes).ok()?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() == "cache_mb" {
            return value.trim().parse::<usize>().ok();
        }
    }
    None
}

fn resolve_repo_path(path: &Path) -> PathBuf {
    if path.is_absolute() || path.exists() {
        return normalize_existing_path(path);
    }
    normalize_existing_path(&repo_root().join(path))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn normalize_existing_path(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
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
            if duration_ns == 0 {
                return None;
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_mb_is_read_from_shared_run_cfg() {
        let run_cfg = repo_root().join("configs/memcached/default/run.cfg");
        assert_eq!(cache_mb_from_run_cfg(&run_cfg), Some(64));
    }

    #[test]
    fn from_vm_uses_vm_level_attached_config() {
        let scenario: crate::config::Scenario =
            serde_json::from_str(include_str!("../../memcached-canonical-short.json"))
                .expect("memcached short parses");
        let lc = scenario.vms.iter().find(|vm| vm.id == "lc").expect("lc VM");
        let workload = MemcachedWorkload::from_vm(lc).expect("memcached workload builds");
        assert_eq!(workload.cache_mb, 64);
        assert_eq!(workload.driver_concurrency, 64);

        let attached_dirs = explicit_attached_dirs_from_vm(lc);
        let config_dir = attached_dirs
            .iter()
            .find(|dir| dir.label == "config")
            .expect("config attached_dir");
        assert!(config_dir.host_path.ends_with("configs/memcached/default"));
        assert_eq!(cache_mb_from_attached_dirs(&attached_dirs), Some(64));
    }

    #[test]
    fn rate_phases_skip_zero_duration_tail() {
        let ctx = WorkloadContext {
            actuation_mode: crate::config::ActuationMode::Kflux,
            duration: Duration::from_secs(30),
            lc_pattern: crate::config::LcPattern::A,
            network_target_host: "127.0.0.1".to_string(),
            phase_plan: crate::config::EffectivePhasePlan {
                total_duration_s: 30,
                phases: vec![
                    crate::config::EffectivePhase {
                        name: "low".to_string(),
                        measured: true,
                        lc_pressure: false,
                        lc_rate_qps: Some(1000.0),
                        start_offset_ns: 0,
                        end_offset_ns: 10,
                    },
                    crate::config::EffectivePhase {
                        name: "tail".to_string(),
                        measured: false,
                        lc_pressure: false,
                        lc_rate_qps: Some(1000.0),
                        start_offset_ns: 10,
                        end_offset_ns: 10,
                    },
                ],
            },
            phase_start: crate::workloads::PhaseStart::released(Instant::now(), 0),
            phase_zero_instant: Instant::now(),
            phase_zero_tsc: 0,
            ready_notifier: None,
            role: crate::config::VmRole::LatencyCritical,
            scenario_vm_id: "lc".to_string(),
            server_tsc_khz: None,
            snapshot_dir: PathBuf::new(),
            stop_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            telemetry_sink: None,
            vm_id: Some(0),
        };
        let phases = rate_phases_from_ctx(&ctx);
        assert_eq!(phases.len(), 1);
        assert_eq!(phases[0].name, "low");
    }
}
