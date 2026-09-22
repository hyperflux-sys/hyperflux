//! Scenario JSON schema (v1) — deserialization + validation.
//!
//! The schema lives at `docs/reference/scenarios-schema.md`; the canonical
//! scenario lives at `eval/scenarios/colocation-canonical.json` and its
//! short-variant at `eval/scenarios/colocation-canonical-short.json`.
//!
//! This module:
//!   * Defines strongly-typed Rust analogues of every schema field.
//!   * Parses a JSON file via [`Scenario::load`].
//!   * Enforces the eight validation rules from the schema doc's
//!     "Validation rules" section. Violations surface as
//!     [`ScenarioError`] pointing at the offending JSON key path.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Supported schema version for this crate. Bumping is an
/// additive-breaking event: old parsers reject new values.
pub const SUPPORTED_SCHEMA_VERSION: u32 = 1;

/// Scenario-level sanity ceiling for the sum of `guaranteed_cores`
/// across all VMs. Matches the default `active_core_limit` used by
/// hyperflux-vmm's orchestrator.
/// If `∑ guaranteed_cores` exceeds this, the daemon's first-start
/// reservation would fail; surface the misconfiguration at schema
/// validation time instead.
pub const MANAGED_CORE_LIMIT_DEFAULT: usize = 16;

/// Top-level scenario document (one `colocation-canonical*.json` file).
///
/// Field-for-field mirror of the JSON schema. Unknown fields are
/// rejected by `#[serde(deny_unknown_fields)]` so typos are caught
/// early.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub schema_version: u32,
    pub name: String,
    pub description: String,
    pub duration_s: u64,
    pub actuation_mode: ActuationMode,
    pub lc_pattern: LcPattern,
    pub snapshot_root: PathBuf,
    pub vms: Vec<VmConfig>,
    pub telemetry: TelemetryConfig,
}

/// Per-VM configuration slot. The variant under [`VmConfig::workload`]
/// is a discriminated union driven by the JSON `workload` field.
///
/// NOTE: `deny_unknown_fields` is intentionally omitted here because
/// serde forbids its combination with `#[serde(flatten)]`. The
/// per-variant [`WorkloadKind`] definitions still use
/// `deny_unknown_fields` so typos inside a workload block are caught.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VmConfig {
    pub id: String,
    pub role: VmRole,
    pub vcpus_max: usize,
    pub memory_mb: usize,
    /// Optional guaranteed-cores override. If `None`, the scenario
    /// orchestrator applies priority-based defaults:
    /// - LC (`VmRole::LatencyCritical`) → `guaranteed_cores = vcpus_max`
    /// - BE (`VmRole::BestEffort`)      → `guaranteed_cores = 0`
    ///
    /// When `Some(n)`, `n` is clamped to `[0, vcpus_max]` at daemon
    /// plumbing time but a value above
    /// `vcpus_max` fails scenario validation so the misconfiguration
    /// is surfaced early instead of silently clamped.
    #[serde(default)]
    pub guaranteed_cores: Option<usize>,
    /// Guest resident-vCPU floor for voluntary idle yield. This is separate
    /// from host-side `guaranteed_cores`: forced park/preemption can still
    /// reclaim cores, but idle LC servers can keep a warm executor floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spinning_vcpus: Option<usize>,
    /// Optional import path for a HyperFlux VM TOML. This is an escape
    /// hatch for ad hoc runs; canonical scenarios should prefer the
    /// explicit VM-level fields below so the benchmark manifest shows the
    /// boot contract directly.
    #[serde(default)]
    pub hyperflux_config: Option<PathBuf>,
    /// Static guest ELF for this VM. Relative paths resolve from the repo
    /// root. Mutually exclusive with `hyperflux_config` and
    /// `guest_elf_by_lc_pattern`.
    #[serde(default)]
    pub guest_elf: Option<PathBuf>,
    /// Pattern-selected guest ELFs for LC benchmarks whose guest binary
    /// changes with the runner's `--lc-pattern` override. The orchestrator
    /// selects the entry for the effective pattern at boot time.
    #[serde(default)]
    pub guest_elf_by_lc_pattern: BTreeMap<LcPattern, PathBuf>,
    /// Static host directories attached to this VM at boot. Dynamic
    /// workload attachments, such as TPC-H dataset directories, may still be
    /// supplied by the workload adapter and are merged by the orchestrator.
    #[serde(default)]
    pub attached_dirs: Vec<ScenarioAttachedDir>,
    /// Guest boot environment variables for this VM. Scenario files use this
    /// for explicit runtime feature gates so benchmark manifests record the
    /// guest-visible contract directly.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(flatten)]
    pub workload: WorkloadKind,
}

/// Discriminated union over per-VM workload configs, tagged by the
/// JSON `workload` field (untagged variants + `rename_all` keep the
/// schema doc's field names verbatim).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "workload", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkloadKind {
    LcMicroservice {
        compute_us: u64,
        slo_p99_us: u64,
        load: LoadShape,
        /// Number of host-side closed-loop driver threads. Each thread
        /// runs the full scheduled load at closed-loop one-in-flight,
        /// so aggregate offered concurrency = this value. Required to
        /// produce guest-side queue depth under the policy-tuning
        /// investigation — single-thread drivers never build runqueue
        /// pressure (as observed during
        /// harvest tuning). Optional; defaults to 8 when absent.
        #[serde(default = "default_driver_concurrency")]
        driver_concurrency: u32,
        /// Pattern C only: maximum outstanding requests per persistent
        /// connection. Ignored by Patterns A/B. Defaults to 16 so the
        /// four-connection Pattern C benchmark can expose up to 64
        /// spawn-per-request uThreads without requiring per-scenario tuning.
        #[serde(default = "default_pipeline_window_per_connection")]
        pipeline_window_per_connection: u32,
    },
    TpchContinuous {
        /// Continuous guest implementation. Optional in JSON; defaults to
        /// `partition_scan`, the original continuous mode.
        #[serde(default)]
        mode: TpchContinuousMode,
        queries: Vec<TpchQuery>,
        sf: f64,
        dataset_dir_override: Option<PathBuf>,
    },
    TpchLc {
        #[serde(default = "default_tpch_lc_query")]
        query: TpchQuery,
        sf: f64,
        dataset_dir_override: Option<PathBuf>,
        #[serde(default = "default_tpch_lc_load")]
        load: LoadShape,
        #[serde(default = "default_tpch_lc_connections")]
        connections: u32,
        #[serde(default = "default_tpch_lc_seed")]
        seed: u64,
    },
    X264Be {
        #[serde(default = "default_x264_width")]
        width: u16,
        #[serde(default = "default_x264_height")]
        height: u16,
        #[serde(default = "default_x264_frames")]
        frames: u16,
        #[serde(default = "default_x264_qp")]
        qp: u8,
        #[serde(default = "default_x264_search_range")]
        search_range: u8,
        #[serde(default = "default_x264_connections")]
        connections: usize,
        #[serde(default = "default_x264_workers")]
        workers: usize,
        #[serde(default = "default_x264_seed")]
        seed: u64,
        #[serde(default = "default_x264_max_connections")]
        max_connections: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        active_start_s: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        active_duration_s: Option<u64>,
    },
    MemcachedLc {
        #[serde(default)]
        profile: MemcachedProfile,
        #[serde(default = "default_memcached_keyspace")]
        keyspace: u64,
        #[serde(default = "default_memcached_value_bytes")]
        value_bytes: usize,
        #[serde(default = "default_memcached_cache_mb")]
        cache_mb: usize,
        #[serde(default = "default_memcached_load")]
        load: LoadShape,
        #[serde(default = "default_driver_concurrency")]
        driver_concurrency: u32,
        #[serde(default = "default_memcached_pipeline_window")]
        pipeline_window_per_connection: u32,
        #[serde(default)]
        warmup_ops: u64,
        #[serde(default = "default_memcached_seed")]
        seed: u64,
    },
    WebserverLc {
        #[serde(default)]
        endpoint: WebserverEndpoint,
        #[serde(default = "default_webserver_compute_iters")]
        compute_iters: u32,
        #[serde(default = "default_webserver_load")]
        load: LoadShape,
        #[serde(default = "default_webserver_wrk_threads")]
        wrk_threads: u32,
        #[serde(default = "default_webserver_connections")]
        connections: u32,
        #[serde(default)]
        warmup_seconds: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        telemetry_interval_s: Option<u64>,
    },
    AdversarialDonor {
        variant: AdversarialVariant,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScenarioAttachedDir {
    pub label: String,
    pub host_path: PathBuf,
}

/// Serde default for `LcMicroservice::driver_concurrency` — see the field
/// doc for why N = 8 is the baseline (matches the 8 vCPU guest ceiling
/// so a fully-harvested LC can be exactly saturated by the driver).
fn default_driver_concurrency() -> u32 {
    8
}

fn default_pipeline_window_per_connection() -> u32 {
    16
}

fn default_memcached_keyspace() -> u64 {
    100_000
}

fn default_memcached_value_bytes() -> usize {
    256
}

fn default_memcached_cache_mb() -> usize {
    64
}

fn default_memcached_pipeline_window() -> u32 {
    1
}

fn default_memcached_seed() -> u64 {
    1
}

fn default_memcached_load() -> LoadShape {
    LoadShape::Poisson {
        mean_qps: 10_000.0,
        seed: 1,
    }
}

fn default_webserver_compute_iters() -> u32 {
    webserver_common::DEFAULT_COMPUTE_ITERS
}

fn default_webserver_wrk_threads() -> u32 {
    4
}

fn default_webserver_connections() -> u32 {
    64
}

fn default_webserver_load() -> LoadShape {
    LoadShape::Poisson {
        mean_qps: 10_000.0,
        seed: 1,
    }
}

fn default_tpch_lc_query() -> TpchQuery {
    TpchQuery::Q1
}

fn default_tpch_lc_load() -> LoadShape {
    LoadShape::Poisson {
        mean_qps: 50.0,
        seed: 1,
    }
}

fn default_tpch_lc_connections() -> u32 {
    4
}

fn default_tpch_lc_seed() -> u64 {
    1
}

fn default_x264_width() -> u16 {
    x264_common::DEFAULT_WIDTH
}

fn default_x264_height() -> u16 {
    x264_common::DEFAULT_HEIGHT
}

fn default_x264_frames() -> u16 {
    x264_common::DEFAULT_FRAMES
}

fn default_x264_qp() -> u8 {
    x264_common::DEFAULT_QP
}

fn default_x264_search_range() -> u8 {
    x264_common::DEFAULT_SEARCH_RANGE
}

fn default_x264_connections() -> usize {
    4
}

fn default_x264_workers() -> usize {
    8
}

fn default_x264_seed() -> u64 {
    1
}

fn default_x264_max_connections() -> usize {
    x264_common::DEFAULT_MAX_CONNECTIONS
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VmRole {
    LatencyCritical,
    BestEffort,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ActuationMode {
    Affinity,
    Kflux,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "lowercase")]
pub enum LcPattern {
    A,
    B,
    C,
}

impl LcPattern {
    /// Discriminator used when routing `WorkloadMetric.target`.
    pub fn target(self) -> &'static str {
        match self {
            Self::A => "lc_a",
            Self::B => "lc_b",
            Self::C => "lc_c",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TpchQuery {
    Q1,
    Q6,
}

impl TpchQuery {
    pub fn target(self) -> &'static str {
        match self {
            Self::Q1 => "q1",
            Self::Q6 => "q6",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TpchContinuousMode {
    #[default]
    PartitionScan,
    QueryBarrier,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum MemcachedProfile {
    YcsbA,
    #[default]
    YcsbB,
    YcsbC,
}

impl MemcachedProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::YcsbA => "ycsb-a",
            Self::YcsbB => "ycsb-b",
            Self::YcsbC => "ycsb-c",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WebserverEndpoint {
    Plaintext,
    Json,
    #[default]
    Compute,
    Healthz,
}

impl WebserverEndpoint {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Json => "json",
            Self::Compute => "compute",
            Self::Healthz => "healthz",
        }
    }

    pub fn to_common(self, compute_iters: u32) -> webserver_common::Endpoint {
        match self {
            Self::Plaintext => webserver_common::Endpoint::Plaintext,
            Self::Json => webserver_common::Endpoint::Json,
            Self::Compute => webserver_common::Endpoint::Compute {
                iters: compute_iters,
            },
            Self::Healthz => webserver_common::Endpoint::Health,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdversarialVariant {
    ComputeBound,
    LockHolding,
}

/// Load-shape config for the LC workload (step_function or poisson).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "shape", rename_all = "snake_case", deny_unknown_fields)]
pub enum LoadShape {
    StepFunction {
        rate_low_qps: f64,
        rate_high_qps: f64,
        t_low_pre_s: u64,
        t_burst_s: u64,
        t_low_post_s: u64,
        t_tail_s: u64,
        seed: u64,
    },
    Poisson {
        mean_qps: f64,
        seed: u64,
    },
    PhasedStepFunction {
        seed: u64,
        phases: Vec<LoadPhase>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadPhase {
    pub name: String,
    pub duration_s: u64,
    pub rate_qps: f64,
    pub measured: bool,
    pub lc_pressure: bool,
}

/// Runner-effective load timeline. Legacy step functions are translated into
/// this form so all workloads and evaluators consume one clock contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectivePhasePlan {
    pub total_duration_s: u64,
    pub phases: Vec<EffectivePhase>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectivePhase {
    pub name: String,
    pub measured: bool,
    pub lc_pressure: bool,
    pub lc_rate_qps: Option<f64>,
    pub start_offset_ns: u64,
    pub end_offset_ns: u64,
}

impl Scenario {
    pub fn effective_phase_plan(&self) -> EffectivePhasePlan {
        let plans: Vec<EffectivePhasePlan> = self
            .vms
            .iter()
            .filter_map(|vm| vm.effective_phase_plan(self.duration_s))
            .collect();

        let Some(first) = plans.first() else {
            return EffectivePhasePlan {
                total_duration_s: self.duration_s,
                phases: vec![EffectivePhase {
                    name: "run".to_string(),
                    measured: true,
                    lc_pressure: false,
                    lc_rate_qps: None,
                    start_offset_ns: 0,
                    end_offset_ns: seconds_to_nanos(self.duration_s),
                }],
            };
        };

        let mut merged = first.clone();
        for (idx, phase) in merged.phases.iter_mut().enumerate() {
            let mut aggregate_rate = 0.0f64;
            let mut saw_rate = false;
            let mut pressure = phase.lc_pressure;
            for plan in &plans {
                if let Some(other) = plan.phases.get(idx) {
                    if let Some(rate) = other.lc_rate_qps {
                        aggregate_rate += rate;
                        saw_rate = true;
                    }
                    pressure |= other.lc_pressure;
                }
            }
            phase.lc_rate_qps = saw_rate.then_some(aggregate_rate);
            phase.lc_pressure = pressure;
        }
        merged
    }

    pub fn effective_phase_plan_for_vm(&self, vm: &VmConfig) -> EffectivePhasePlan {
        vm.effective_phase_plan(self.duration_s)
            .unwrap_or_else(|| self.effective_phase_plan())
    }

    fn requires_measured_lc_pressure_phase(&self) -> bool {
        self.name.starts_with("colocation-canonical")
    }

    fn validate_lc_phase_alignment(&self) -> Result<(), ScenarioError> {
        let plans: Vec<(&str, EffectivePhasePlan)> = self
            .vms
            .iter()
            .filter(|vm| vm.role == VmRole::LatencyCritical)
            .filter_map(|vm| {
                vm.effective_phase_plan(self.duration_s)
                    .map(|plan| (vm.id.as_str(), plan))
            })
            .collect();

        let Some((base_id, base)) = plans.first() else {
            return Ok(());
        };
        for (vm_id, plan) in plans.iter().skip(1) {
            if plan.phases.len() != base.phases.len() {
                return Err(ScenarioError::Validation {
                    key: "vms[*].load.phases".into(),
                    reason: format!(
                        "latency-critical VM '{}' phase count {} does not match VM '{}' phase count {}",
                        vm_id,
                        plan.phases.len(),
                        base_id,
                        base.phases.len()
                    ),
                });
            }
            for (idx, (left, right)) in base.phases.iter().zip(&plan.phases).enumerate() {
                if left.name != right.name
                    || left.measured != right.measured
                    || left.start_offset_ns != right.start_offset_ns
                    || left.end_offset_ns != right.end_offset_ns
                {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].load.phases[{}]", vm_id, idx),
                        reason: format!(
                            "latency-critical VM '{}' phase '{}' does not align with VM '{}' phase '{}'; multi-LC scenarios require identical phase names, measured flags, and boundaries",
                            vm_id, right.name, base_id, left.name
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

impl VmConfig {
    pub fn effective_phase_plan(&self, total_duration_s: u64) -> Option<EffectivePhasePlan> {
        match &self.workload {
            WorkloadKind::LcMicroservice { load, .. }
            | WorkloadKind::MemcachedLc { load, .. }
            | WorkloadKind::WebserverLc { load, .. }
            | WorkloadKind::TpchLc { load, .. } => {
                Some(load.effective_phase_plan(total_duration_s))
            }
            _ => None,
        }
    }
}

impl LoadShape {
    pub fn effective_phase_plan(&self, total_duration_s: u64) -> EffectivePhasePlan {
        let mut cursor_s = 0u64;
        let mut phases = Vec::new();
        match self {
            Self::StepFunction {
                rate_low_qps,
                rate_high_qps,
                t_low_pre_s,
                t_burst_s,
                t_low_post_s,
                t_tail_s,
                ..
            } => {
                push_effective_phase(
                    &mut phases,
                    &mut cursor_s,
                    "pre",
                    *t_low_pre_s,
                    *rate_low_qps,
                    true,
                    false,
                );
                push_effective_phase(
                    &mut phases,
                    &mut cursor_s,
                    "burst",
                    *t_burst_s,
                    *rate_high_qps,
                    true,
                    true,
                );
                push_effective_phase(
                    &mut phases,
                    &mut cursor_s,
                    "post",
                    *t_low_post_s,
                    *rate_low_qps,
                    true,
                    false,
                );
                push_effective_phase(
                    &mut phases,
                    &mut cursor_s,
                    "tail",
                    *t_tail_s,
                    *rate_low_qps,
                    true,
                    false,
                );
            }
            Self::Poisson { mean_qps, .. } => {
                push_effective_phase(
                    &mut phases,
                    &mut cursor_s,
                    "poisson",
                    total_duration_s,
                    *mean_qps,
                    true,
                    false,
                );
            }
            Self::PhasedStepFunction { phases: input, .. } => {
                for phase in input {
                    push_effective_phase(
                        &mut phases,
                        &mut cursor_s,
                        &phase.name,
                        phase.duration_s,
                        phase.rate_qps,
                        phase.measured,
                        phase.lc_pressure,
                    );
                }
            }
        }
        EffectivePhasePlan {
            total_duration_s,
            phases,
        }
    }
}

fn push_effective_phase(
    phases: &mut Vec<EffectivePhase>,
    cursor_s: &mut u64,
    name: &str,
    duration_s: u64,
    rate_qps: f64,
    measured: bool,
    lc_pressure: bool,
) {
    let start_offset_ns = seconds_to_nanos(*cursor_s);
    *cursor_s = cursor_s.saturating_add(duration_s);
    let end_offset_ns = seconds_to_nanos(*cursor_s);
    phases.push(EffectivePhase {
        name: name.to_string(),
        measured,
        lc_pressure,
        lc_rate_qps: Some(rate_qps),
        start_offset_ns,
        end_offset_ns,
    });
}

fn seconds_to_nanos(seconds: u64) -> u64 {
    seconds.saturating_mul(1_000_000_000)
}

fn validate_phased_step_function(
    vm_id: &str,
    phases: &[LoadPhase],
    duration_s: u64,
    require_lc_pressure: bool,
) -> Result<(), ScenarioError> {
    if phases.is_empty() {
        return Err(ScenarioError::Validation {
            key: format!("vms[id={}].load.phases", vm_id),
            reason: "phased_step_function requires at least one phase".into(),
        });
    }

    let mut seen = HashSet::new();
    let mut sum = 0u64;
    let mut measured_count = 0usize;
    let mut measured_pressure_count = 0usize;
    for phase in phases {
        let name = phase.name.trim();
        if name.is_empty() {
            return Err(ScenarioError::Validation {
                key: format!("vms[id={}].load.phases[*].name", vm_id),
                reason: "phase names must be nonempty".into(),
            });
        }
        if !seen.insert(name.to_string()) {
            return Err(ScenarioError::Validation {
                key: format!("vms[id={}].load.phases[*].name", vm_id),
                reason: format!("duplicate phase name '{}'", phase.name),
            });
        }
        if phase.duration_s == 0 {
            return Err(ScenarioError::Validation {
                key: format!(
                    "vms[id={}].load.phases[name={}].duration_s",
                    vm_id, phase.name
                ),
                reason: "duration_s must be > 0".into(),
            });
        }
        if !phase.rate_qps.is_finite() || phase.rate_qps < 0.0 {
            return Err(ScenarioError::Validation {
                key: format!(
                    "vms[id={}].load.phases[name={}].rate_qps",
                    vm_id, phase.name
                ),
                reason: format!("rate_qps ({}) must be finite and >= 0", phase.rate_qps),
            });
        }
        if phase.measured && phase.rate_qps == 0.0 {
            return Err(ScenarioError::Validation {
                key: format!(
                    "vms[id={}].load.phases[name={}].rate_qps",
                    vm_id, phase.name
                ),
                reason: "measured phases must have rate_qps > 0".into(),
            });
        }
        if phase.lc_pressure && !phase.measured {
            return Err(ScenarioError::Validation {
                key: format!(
                    "vms[id={}].load.phases[name={}].lc_pressure",
                    vm_id, phase.name
                ),
                reason: "lc_pressure phases must also be measured".into(),
            });
        }
        if phase.measured {
            measured_count += 1;
            if phase.lc_pressure {
                measured_pressure_count += 1;
            }
        }
        sum = sum
            .checked_add(phase.duration_s)
            .ok_or_else(|| ScenarioError::Validation {
                key: format!("vms[id={}].load.phases", vm_id),
                reason: "phase durations overflow u64".into(),
            })?;
    }

    if sum != duration_s {
        return Err(ScenarioError::Validation {
            key: format!("vms[id={}].load.phases", vm_id),
            reason: format!(
                "phased_step_function phases sum to {}, must equal duration_s={}",
                sum, duration_s
            ),
        });
    }
    if measured_count == 0 {
        return Err(ScenarioError::Validation {
            key: format!("vms[id={}].load.phases[*].measured", vm_id),
            reason: "at least one phase must set measured=true".into(),
        });
    }
    if require_lc_pressure && measured_pressure_count != 1 {
        return Err(ScenarioError::Validation {
            key: format!("vms[id={}].load.phases[*].lc_pressure", vm_id),
            reason: format!(
                "canonical colocation scenarios require exactly one measured lc_pressure phase, found {}",
                measured_pressure_count
            ),
        });
    }

    Ok(())
}

fn validate_load_shape(
    vm_id: &str,
    load: &LoadShape,
    duration_s: u64,
) -> Result<(), ScenarioError> {
    match load {
        LoadShape::StepFunction {
            rate_low_qps,
            rate_high_qps,
            t_low_pre_s,
            t_burst_s,
            t_low_post_s,
            t_tail_s,
            ..
        } => {
            let sum = t_low_pre_s + t_burst_s + t_low_post_s + t_tail_s;
            if sum != duration_s {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].load", vm_id),
                    reason: format!(
                        "step_function segments sum to {}, must equal duration_s={}",
                        sum, duration_s
                    ),
                });
            }
            if !(rate_high_qps > rate_low_qps) {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].load", vm_id),
                    reason: format!(
                        "rate_high_qps ({}) must be > rate_low_qps ({})",
                        rate_high_qps, rate_low_qps
                    ),
                });
            }
        }
        LoadShape::Poisson { mean_qps, .. } => {
            if !mean_qps.is_finite() || !(*mean_qps > 0.0) {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].load", vm_id),
                    reason: format!("poisson mean_qps ({}) must be > 0", mean_qps),
                });
            }
        }
        LoadShape::PhasedStepFunction { phases, .. } => {
            validate_phased_step_function(vm_id, phases, duration_s, false)?;
        }
    }
    Ok(())
}

/// `telemetry` block in the scenario JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    pub file_name: String,
    pub emit_workload_metrics: bool,
    pub emit_harvest_events: bool,
    #[serde(default)]
    pub emit_runtime_transfers: bool,
}

/// Structured error for scenario load + validation. Each variant
/// references a JSON key path so operators can fix the offending file
/// quickly. Hand-rolled `Display`/`Error` to avoid pulling in the
/// `thiserror` crate for this one type.
#[derive(Debug)]
pub enum ScenarioError {
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    Parse {
        path: PathBuf,
        source: serde_json::Error,
    },
    UnsupportedSchemaVersion {
        found: u32,
        expected: u32,
    },
    Validation {
        key: String,
        reason: String,
    },
}

impl std::fmt::Display for ScenarioError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { path, source } => {
                write!(
                    f,
                    "failed to read scenario file {}: {}",
                    path.display(),
                    source
                )
            }
            Self::Parse { path, source } => {
                write!(
                    f,
                    "failed to parse scenario JSON {}: {}",
                    path.display(),
                    source
                )
            }
            Self::UnsupportedSchemaVersion { found, expected } => write!(
                f,
                "schema_version {} is not supported by this build (expected {})",
                found, expected
            ),
            Self::Validation { key, reason } => write!(f, "validation: {}: {}", key, reason),
        }
    }
}

impl std::error::Error for ScenarioError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            Self::Parse { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl Scenario {
    /// Load and fully validate a scenario JSON file.
    pub fn load<P: AsRef<Path>>(path: P) -> Result<Self, ScenarioError> {
        let path = path.as_ref();
        let bytes = fs::read(path).map_err(|source| ScenarioError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        let scenario: Self =
            serde_json::from_slice(&bytes).map_err(|source| ScenarioError::Parse {
                path: path.to_path_buf(),
                source,
            })?;
        scenario.validate()?;
        Ok(scenario)
    }

    /// Enforce the eight validation rules from
    /// `docs/reference/scenarios-schema.md` §"Validation rules".
    pub fn validate(&self) -> Result<(), ScenarioError> {
        // Rule 1: schema_version == SUPPORTED_SCHEMA_VERSION
        if self.schema_version != SUPPORTED_SCHEMA_VERSION {
            return Err(ScenarioError::UnsupportedSchemaVersion {
                found: self.schema_version,
                expected: SUPPORTED_SCHEMA_VERSION,
            });
        }
        // Rule 2: duration_s > 0
        if self.duration_s == 0 {
            return Err(ScenarioError::Validation {
                key: "duration_s".into(),
                reason: "must be > 0".into(),
            });
        }
        // Rule 5: vms non-empty + unique ids
        if self.vms.is_empty() {
            return Err(ScenarioError::Validation {
                key: "vms".into(),
                reason: "must contain at least one VM".into(),
            });
        }
        for (i, a) in self.vms.iter().enumerate() {
            for b in &self.vms[..i] {
                if a.id == b.id {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[*].id"),
                        reason: format!("duplicate id '{}'", a.id),
                    });
                }
            }
        }
        // Rule 7: memory_mb multiple of 2 MB (only enforced above the
        // hybrid PT boundary; our VMs are always ≥ 32 MB, so always apply).
        for vm in &self.vms {
            if vm.memory_mb == 0 || vm.memory_mb % 2 != 0 {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].memory_mb", vm.id),
                    reason: format!(
                        "{} is not a positive multiple of 2 MB (hybrid PT geometry)",
                        vm.memory_mb
                    ),
                });
            }
        }
        // VM boot-source fields are common to every workload. Ad hoc runs may
        // import a HyperFlux TOML, but canonical benchmark scenarios should
        // spell out their guest ELF and static attached dirs directly here.
        for vm in &self.vms {
            if vm.hyperflux_config.is_some()
                && (vm.guest_elf.is_some()
                    || !vm.guest_elf_by_lc_pattern.is_empty()
                    || !vm.attached_dirs.is_empty())
            {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].hyperflux_config", vm.id),
                    reason: "use either hyperflux_config or explicit VM boot fields, not both"
                        .into(),
                });
            }
            if vm.guest_elf.is_some() && !vm.guest_elf_by_lc_pattern.is_empty() {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].guest_elf", vm.id),
                    reason: "guest_elf is mutually exclusive with guest_elf_by_lc_pattern".into(),
                });
            }
            if !vm.guest_elf_by_lc_pattern.is_empty()
                && !vm.guest_elf_by_lc_pattern.contains_key(&self.lc_pattern)
            {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].guest_elf_by_lc_pattern", vm.id),
                    reason: format!(
                        "missing guest ELF for default lc_pattern={:?}",
                        self.lc_pattern
                    ),
                });
            }
            let mut labels = HashSet::new();
            for (idx, dir) in vm.attached_dirs.iter().enumerate() {
                if dir.label.is_empty() {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].attached_dirs[{}].label", vm.id, idx),
                        reason: "attached directory label must not be empty".into(),
                    });
                }
                if !labels.insert(dir.label.as_str()) {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].attached_dirs[{}].label", vm.id, idx),
                        reason: format!("duplicate attached directory label '{}'", dir.label),
                    });
                }
                if dir.host_path.as_os_str().is_empty() {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].attached_dirs[{}].host_path", vm.id, idx),
                        reason: "attached directory host_path must not be empty".into(),
                    });
                }
            }
            for key in vm.env.keys() {
                if key.is_empty() {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].env", vm.id),
                        reason: "guest env key must not be empty".into(),
                    });
                }
                if key.contains('=') {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].env.{}", vm.id, key),
                        reason: "guest env key must not contain '='".into(),
                    });
                }
            }
            if matches!(
                vm.workload,
                WorkloadKind::MemcachedLc { .. }
                    | WorkloadKind::WebserverLc { .. }
                    | WorkloadKind::TpchLc { .. }
            ) && vm.hyperflux_config.is_none()
                && vm.guest_elf.is_none()
                && vm.guest_elf_by_lc_pattern.is_empty()
            {
                return Err(ScenarioError::Validation {
                    key: format!("vms[id={}].guest_elf", vm.id),
                    reason:
                        "memcached_lc/webserver_lc/tpch_lc requires a VM-level guest_elf, guest_elf_by_lc_pattern, or hyperflux_config"
                            .into(),
                });
            }
        }

        // Rule 6: at least one latency-critical VM per scenario. The canonical
        // scenarios use exactly one LC; 2x2 controlled colocation runs use
        // multiple LC VMs on one shared phase clock.
        let lc_count = self
            .vms
            .iter()
            .filter(|v| v.role == VmRole::LatencyCritical)
            .count();
        if lc_count == 0 {
            return Err(ScenarioError::Validation {
                key: "vms[*].role".into(),
                reason: "expected at least 1 latency_critical VM, found 0".into(),
            });
        }

        // Rules 3 + 4 + 8: per-workload invariants.
        for vm in &self.vms {
            match &vm.workload {
                WorkloadKind::LcMicroservice { load, .. } => match load {
                    LoadShape::StepFunction {
                        rate_low_qps,
                        rate_high_qps,
                        t_low_pre_s,
                        t_burst_s,
                        t_low_post_s,
                        t_tail_s,
                        ..
                    } => {
                        // Rule 3: sum of step segments must equal duration_s
                        let sum = t_low_pre_s + t_burst_s + t_low_post_s + t_tail_s;
                        if sum != self.duration_s {
                            return Err(ScenarioError::Validation {
                                key: format!("vms[id={}].load", vm.id),
                                reason: format!(
                                    "step_function segments sum to {}, must equal duration_s={}",
                                    sum, self.duration_s
                                ),
                            });
                        }
                        // Rule 4: rate_high > rate_low
                        if !(rate_high_qps > rate_low_qps) {
                            return Err(ScenarioError::Validation {
                                key: format!("vms[id={}].load", vm.id),
                                reason: format!(
                                    "rate_high_qps ({}) must be > rate_low_qps ({})",
                                    rate_high_qps, rate_low_qps
                                ),
                            });
                        }
                    }
                    LoadShape::Poisson { mean_qps, .. } => {
                        if !mean_qps.is_finite() || !(*mean_qps > 0.0) {
                            return Err(ScenarioError::Validation {
                                key: format!("vms[id={}].load", vm.id),
                                reason: format!("poisson mean_qps ({}) must be > 0", mean_qps),
                            });
                        }
                    }
                    LoadShape::PhasedStepFunction { phases, .. } => {
                        validate_phased_step_function(
                            &vm.id,
                            phases,
                            self.duration_s,
                            self.requires_measured_lc_pressure_phase(),
                        )?;
                    }
                },
                WorkloadKind::TpchContinuous { queries, sf, .. } => {
                    if vm.role == VmRole::LatencyCritical {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].workload", vm.id),
                            reason:
                                "tpch_continuous is a closed-loop BE donor workload; use an open-loop TPC-H LC adapter for latency_critical mode"
                                    .into(),
                        });
                    }
                    if queries.is_empty() {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].queries", vm.id),
                            reason: "tpch_continuous requires at least one query".into(),
                        });
                    }
                    // Rule 8: sf ∈ {0.01, 0.1, 1.0} (pre-generated datasets).
                    // Approximate float equality via scaled compare.
                    let allowed = [0.01_f64, 0.1_f64, 1.0_f64];
                    let ok = allowed.iter().any(|a| (a - sf).abs() < 1e-9);
                    if !ok {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].sf", vm.id),
                            reason: format!(
                                "{} is not a pre-generated scale factor (expected one of 0.01, 0.1, 1.0)",
                                sf
                            ),
                        });
                    }
                }
                WorkloadKind::TpchLc {
                    query,
                    sf,
                    load,
                    connections,
                    ..
                } => {
                    if vm.role != VmRole::LatencyCritical {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].workload", vm.id),
                            reason:
                                "tpch_lc is an open-loop latency-critical workload; use tpch_continuous for best_effort mode"
                                    .into(),
                        });
                    }
                    if *query != TpchQuery::Q1 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].query", vm.id),
                            reason: "tpch_lc currently supports only q1".into(),
                        });
                    }
                    let allowed = [0.01_f64, 0.1_f64, 1.0_f64];
                    let ok = allowed.iter().any(|a| (a - sf).abs() < 1e-9);
                    if !ok {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].sf", vm.id),
                            reason: format!(
                                "{} is not a pre-generated scale factor (expected one of 0.01, 0.1, 1.0)",
                                sf
                            ),
                        });
                    }
                    if *connections == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].connections", vm.id),
                            reason: "tpch_lc connections must be > 0".into(),
                        });
                    }
                    validate_load_shape(&vm.id, load, self.duration_s)?;
                }
                WorkloadKind::X264Be {
                    width,
                    height,
                    frames,
                    qp,
                    search_range,
                    connections,
                    max_connections,
                    active_start_s,
                    active_duration_s,
                    ..
                } => {
                    if vm.role == VmRole::LatencyCritical {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].workload", vm.id),
                            reason:
                                "x264_be is a closed-loop BE donor workload; use an open-loop encoder LC adapter for latency_critical mode"
                                    .into(),
                        });
                    }
                    if *width == 0 || *width > x264_common::MAX_DIMENSION {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].width", vm.id),
                            reason: format!(
                                "x264_be width must be in 1..={}",
                                x264_common::MAX_DIMENSION
                            ),
                        });
                    }
                    if *height == 0 || *height > x264_common::MAX_DIMENSION {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].height", vm.id),
                            reason: format!(
                                "x264_be height must be in 1..={}",
                                x264_common::MAX_DIMENSION
                            ),
                        });
                    }
                    if *frames == 0 || *frames > x264_common::MAX_FRAMES_PER_REQUEST {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].frames", vm.id),
                            reason: format!(
                                "x264_be frames must be in 1..={}",
                                x264_common::MAX_FRAMES_PER_REQUEST
                            ),
                        });
                    }
                    if *qp == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].qp", vm.id),
                            reason: "x264_be qp must be > 0".into(),
                        });
                    }
                    if *search_range == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].search_range", vm.id),
                            reason: "x264_be search_range must be > 0".into(),
                        });
                    }
                    if *connections == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].connections", vm.id),
                            reason: "x264_be connections must be > 0".into(),
                        });
                    }
                    if *max_connections < connections.saturating_add(1) {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].max_connections", vm.id),
                            reason:
                                "x264_be max_connections must leave room for readiness plus driver connections"
                                    .into(),
                        });
                    }
                    match (active_start_s, active_duration_s) {
                        (Some(start), Some(duration)) => {
                            if *duration == 0 {
                                return Err(ScenarioError::Validation {
                                    key: format!("vms[id={}].active_duration_s", vm.id),
                                    reason: "x264_be active_duration_s must be > 0".into(),
                                });
                            }
                            if start.saturating_add(*duration) > self.duration_s {
                                return Err(ScenarioError::Validation {
                                    key: format!("vms[id={}].active_start_s", vm.id),
                                    reason: format!(
                                        "x264_be active window {}+{} exceeds duration_s={}",
                                        start, duration, self.duration_s
                                    ),
                                });
                            }
                        }
                        (None, None) => {}
                        _ => {
                            return Err(ScenarioError::Validation {
                                key: format!("vms[id={}].active_start_s", vm.id),
                                reason:
                                    "x264_be active_start_s and active_duration_s must be supplied together"
                                        .into(),
                            });
                        }
                    }
                }
                WorkloadKind::MemcachedLc {
                    keyspace,
                    value_bytes,
                    cache_mb,
                    load,
                    driver_concurrency,
                    pipeline_window_per_connection,
                    ..
                } => {
                    if *keyspace == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].keyspace", vm.id),
                            reason: "memcached_lc keyspace must be > 0".into(),
                        });
                    }
                    if *value_bytes == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].value_bytes", vm.id),
                            reason: "memcached_lc value_bytes must be > 0".into(),
                        });
                    }
                    if *cache_mb == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].cache_mb", vm.id),
                            reason: "memcached_lc cache_mb must be > 0".into(),
                        });
                    }
                    if *driver_concurrency == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].driver_concurrency", vm.id),
                            reason: "memcached_lc driver_concurrency must be > 0".into(),
                        });
                    }
                    if *pipeline_window_per_connection == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].pipeline_window_per_connection", vm.id),
                            reason: "memcached_lc pipeline_window_per_connection must be > 0"
                                .into(),
                        });
                    }
                    validate_load_shape(&vm.id, load, self.duration_s)?;
                }
                WorkloadKind::WebserverLc {
                    compute_iters,
                    load,
                    wrk_threads,
                    connections,
                    telemetry_interval_s,
                    ..
                } => {
                    if *compute_iters == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].compute_iters", vm.id),
                            reason: "webserver_lc compute_iters must be > 0".into(),
                        });
                    }
                    if *wrk_threads == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].wrk_threads", vm.id),
                            reason: "webserver_lc wrk_threads must be > 0".into(),
                        });
                    }
                    if *connections == 0 {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].connections", vm.id),
                            reason: "webserver_lc connections must be > 0".into(),
                        });
                    }
                    if matches!(telemetry_interval_s, Some(0)) {
                        return Err(ScenarioError::Validation {
                            key: format!("vms[id={}].telemetry_interval_s", vm.id),
                            reason: "webserver_lc telemetry_interval_s must be > 0 when set".into(),
                        });
                    }
                    validate_load_shape(&vm.id, load, self.duration_s)?;
                }
                WorkloadKind::AdversarialDonor { .. } => {}
            }
        }
        self.validate_lc_phase_alignment()?;

        // Rule 9: per-VM `guaranteed_cores` ≤ `vcpus_max`.
        // Only enforced when the field is explicit; `None` falls back to
        // priority-based defaults which satisfy the bound by construction
        // (LC: = vcpus_max; BE: = 0).
        for vm in &self.vms {
            if let Some(g) = vm.guaranteed_cores {
                if g > vm.vcpus_max {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].guaranteed_cores", vm.id),
                        reason: format!(
                            "guaranteed_cores ({}) exceeds vcpus_max ({})",
                            g, vm.vcpus_max
                        ),
                    });
                }
            }
            if let Some(spin) = vm.spinning_vcpus {
                if spin > vm.vcpus_max {
                    return Err(ScenarioError::Validation {
                        key: format!("vms[id={}].spinning_vcpus", vm.id),
                        reason: format!(
                            "spinning_vcpus ({}) exceeds vcpus_max ({})",
                            spin, vm.vcpus_max
                        ),
                    });
                }
            }
        }

        // Rule 10: ∑ effective guaranteed_cores ≤
        // `MANAGED_CORE_LIMIT_DEFAULT`. The effective value mirrors the
        // orchestrator plumbing: explicit `Some(n)` honored,
        // otherwise LC → vcpus_max, BE → 0. Surfaces a misconfiguration
        // that would otherwise fail at the daemon's first-start reserve.
        let sum_guaranteed: usize = self
            .vms
            .iter()
            .map(|vm| {
                vm.guaranteed_cores.unwrap_or(match vm.role {
                    VmRole::LatencyCritical => vm.vcpus_max,
                    VmRole::BestEffort => 0,
                })
            })
            .sum();
        if sum_guaranteed > MANAGED_CORE_LIMIT_DEFAULT {
            return Err(ScenarioError::Validation {
                key: "vms[*].guaranteed_cores".into(),
                reason: format!(
                    "sum of guaranteed_cores ({}) exceeds managed-core limit ({})",
                    sum_guaranteed, MANAGED_CORE_LIMIT_DEFAULT
                ),
            });
        }

        Ok(())
    }
}

// Replace the placeholder `thiserror` import by the real crate. We
// don't actually depend on thiserror (the eval-scenarios Cargo.toml is
// minimal); hand-roll Display + Error to avoid the dependency.
#[cfg(test)]
mod tests {
    use super::*;

    const CANONICAL: &str = include_str!("../colocation-canonical.json");
    const SHORT: &str = include_str!("../colocation-canonical-short.json");
    const SHORT_QUERY: &str = include_str!("../colocation-canonical-short-query.json");
    const LARGE_PHASE_QUERY: &str =
        include_str!("../colocation-canonical-short-query_large_phase.json");
    const LARGE_PHASE_PATTERN_C: &str =
        include_str!("../colocation-canonical-short-query_large_phase_pattern_c.json");
    const MEMCACHED_SHORT: &str = include_str!("../memcached-canonical-short.json");
    const MEMCACHED_CANONICAL: &str = include_str!("../memcached-canonical.json");
    const WEBSERVER_SHORT: &str = include_str!("../webserver-canonical-short.json");
    const WEBSERVER_CANONICAL: &str = include_str!("../webserver-canonical.json");
    const COLOCATION_2X2_FULL: &str = include_str!("../../colocation-2x2/scenario-full.json");

    #[test]
    fn canonical_parses() {
        let s: Scenario = serde_json::from_str(CANONICAL).expect("canonical JSON must parse");
        s.validate().expect("canonical must validate");
        assert_eq!(s.schema_version, SUPPORTED_SCHEMA_VERSION);
        assert_eq!(s.name, "colocation-canonical");
        assert_eq!(s.duration_s, 120);
        assert_eq!(s.vms.len(), 3);
    }

    #[test]
    fn short_parses() {
        let s: Scenario = serde_json::from_str(SHORT).expect("short JSON must parse");
        s.validate().expect("short must validate");
        assert_eq!(s.duration_s, 30);
        assert_eq!(s.vms.len(), 3);
    }

    #[test]
    fn memcached_lc_parses_with_defaults() {
        let json = r#"{
          "schema_version": 1,
          "name": "memcached-smoke",
          "description": "memcached lc smoke",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/memcached-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 256,
              "workload": "memcached_lc",
              "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
            },
            {
              "id": "adv",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 128,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("memcached JSON must parse");
        s.validate().expect("memcached scenario must validate");
        let lc = s.vms.iter().find(|v| v.id == "lc").expect("lc VM");
        match &lc.workload {
            WorkloadKind::MemcachedLc {
                profile,
                keyspace,
                value_bytes,
                cache_mb,
                pipeline_window_per_connection,
                ..
            } => {
                assert_eq!(*profile, MemcachedProfile::YcsbB);
                assert_eq!(*keyspace, 100_000);
                assert_eq!(*value_bytes, 256);
                assert_eq!(*cache_mb, 64);
                assert_eq!(*pipeline_window_per_connection, 1);
            }
            _ => panic!("lc VM must be memcached_lc"),
        }
    }

    #[test]
    fn memcached_lc_accepts_pipelined_connections() {
        let json = r#"{
          "schema_version": 1,
          "name": "memcached-pipeline-smoke",
          "description": "memcached lc pipeline smoke",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/memcached-pipeline-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 256,
              "workload": "memcached_lc",
              "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux",
              "pipeline_window_per_connection": 4
            },
            {
              "id": "adv",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 128,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("memcached JSON must parse");
        s.validate()
            .expect("memcached pipelined scenario must validate");
    }

    #[test]
    fn x264_be_parses_with_defaults() {
        let json = r#"{
          "schema_version": 1,
          "name": "x264-be-smoke",
          "description": "x264 be smoke",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/x264-be-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 256,
              "workload": "memcached_lc",
              "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 8,
              "memory_mb": 512,
              "guest_elf": "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux",
              "workload": "x264_be"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("x264 JSON must parse");
        s.validate().expect("x264 scenario must validate");
        let be = s.vms.iter().find(|v| v.id == "be").expect("be VM");
        match &be.workload {
            WorkloadKind::X264Be {
                width,
                height,
                frames,
                qp,
                search_range,
                connections,
                workers,
                max_connections,
                ..
            } => {
                assert_eq!(*width, x264_common::DEFAULT_WIDTH);
                assert_eq!(*height, x264_common::DEFAULT_HEIGHT);
                assert_eq!(*frames, x264_common::DEFAULT_FRAMES);
                assert_eq!(*qp, x264_common::DEFAULT_QP);
                assert_eq!(*search_range, x264_common::DEFAULT_SEARCH_RANGE);
                assert_eq!(*connections, 4);
                assert_eq!(*workers, 8);
                assert_eq!(*max_connections, x264_common::DEFAULT_MAX_CONNECTIONS);
            }
            _ => panic!("be VM must be x264_be"),
        }
    }

    #[test]
    fn x264_be_accepts_burst_active_window() {
        let json = r#"{
          "schema_version": 1,
          "name": "x264-burst-window",
          "description": "x264 burst-active smoke",
          "duration_s": 30,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "/tmp/hf",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 8,
              "memory_mb": 256,
              "workload": "memcached_lc",
              "guest_elf": "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 8,
              "memory_mb": 512,
              "guest_elf": "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux",
              "workload": "x264_be",
              "active_start_s": 10,
              "active_duration_s": 10
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("x264 JSON must parse");
        s.validate().expect("x264 active window must validate");
        let be = s.vms.iter().find(|v| v.id == "be").expect("be VM");
        match &be.workload {
            WorkloadKind::X264Be {
                active_start_s,
                active_duration_s,
                ..
            } => {
                assert_eq!(*active_start_s, Some(10));
                assert_eq!(*active_duration_s, Some(10));
            }
            _ => panic!("be VM must be x264_be"),
        }
    }

    #[test]
    fn rejects_x264_be_as_latency_critical() {
        let json = r#"{
          "schema_version": 1,
          "name": "x264-lc-smoke",
          "description": "x264 be as lc",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/x264-lc-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 8,
              "memory_mb": 512,
              "guest_elf": "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux",
              "workload": "x264_be"
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 128,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("x264 lc JSON must parse");
        let err = s.validate().expect_err("x264 BE as LC must fail");
        assert!(err.to_string().contains("closed-loop BE donor"), "{err}");
    }

    #[test]
    fn memcached_lc_rejects_missing_boot_source() {
        let json = r#"{
          "schema_version": 1,
          "name": "memcached-missing-boot",
          "description": "memcached lc missing boot source",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/memcached-missing-boot",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 256,
              "workload": "memcached_lc"
            },
            {
              "id": "adv",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 128,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("memcached JSON must parse");
        let err = s.validate().expect_err("missing guest_elf must fail");
        assert!(
            err.to_string().contains("requires a VM-level guest_elf"),
            "{err}"
        );
    }

    #[test]
    fn memcached_scenario_files_parse() {
        for (raw, name, duration) in [
            (MEMCACHED_SHORT, "memcached-canonical-short", 30),
            (MEMCACHED_CANONICAL, "memcached-canonical", 120),
        ] {
            let s: Scenario = serde_json::from_str(raw).expect("memcached JSON must parse");
            s.validate().expect("memcached scenario must validate");
            assert_eq!(s.name, name);
            assert_eq!(s.duration_s, duration);
            let lc = s.vms.iter().find(|v| v.id == "lc").expect("lc VM");
            assert_eq!(lc.vcpus_max, 8);
            assert_eq!(lc.guaranteed_cores, Some(4));
            assert!(lc.hyperflux_config.is_none());
            assert_eq!(
                lc.guest_elf.as_deref(),
                Some(Path::new(
                    "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
                ))
            );
            assert_eq!(lc.attached_dirs.len(), 1);
            assert_eq!(lc.attached_dirs[0].label, "config");
            assert_eq!(
                lc.attached_dirs[0].host_path,
                PathBuf::from("configs/memcached/default")
            );
            match &lc.workload {
                WorkloadKind::MemcachedLc {
                    driver_concurrency,
                    cache_mb,
                    load,
                    ..
                } => {
                    assert_eq!(*driver_concurrency, 64);
                    assert_eq!(*cache_mb, 64);
                    match load {
                        LoadShape::StepFunction {
                            rate_low_qps,
                            rate_high_qps,
                            ..
                        } => {
                            assert_eq!(*rate_low_qps, 5000.0);
                            assert_eq!(*rate_high_qps, 32000.0);
                        }
                        other => panic!("expected step_function load, got {other:?}"),
                    }
                }
                _ => panic!("lc VM must be memcached_lc"),
            }
            assert_eq!(s.effective_phase_plan().phases[1].name, "burst");
        }
    }

    #[test]
    fn webserver_scenario_files_parse() {
        for (raw, name, duration) in [
            (WEBSERVER_SHORT, "webserver-canonical-short", 30),
            (WEBSERVER_CANONICAL, "webserver-canonical", 120),
        ] {
            let s: Scenario = serde_json::from_str(raw).expect("webserver JSON must parse");
            s.validate().expect("webserver scenario must validate");
            assert_eq!(s.name, name);
            assert_eq!(s.duration_s, duration);
            let lc = s.vms.iter().find(|v| v.id == "lc").expect("lc VM");
            match &lc.workload {
                WorkloadKind::WebserverLc {
                    endpoint,
                    compute_iters,
                    wrk_threads,
                    connections,
                    ..
                } => {
                    assert_eq!(*endpoint, WebserverEndpoint::Compute);
                    assert_eq!(*compute_iters, webserver_common::DEFAULT_COMPUTE_ITERS);
                    assert_eq!(*wrk_threads, 4);
                    assert_eq!(*connections, 64);
                }
                _ => panic!("lc VM must be webserver_lc"),
            }
        }
    }

    #[test]
    fn colocation_2x2_full_scenario_parses_with_per_lc_rates() {
        let s: Scenario = serde_json::from_str(COLOCATION_2X2_FULL).expect("2x2 JSON must parse");
        s.validate().expect("2x2 scenario must validate");
        assert_eq!(s.name, "colocation-2x2-full");
        assert_eq!(
            s.vms
                .iter()
                .filter(|vm| vm.role == VmRole::LatencyCritical)
                .count(),
            2
        );

        let global = s.effective_phase_plan();
        assert_eq!(global.total_duration_s, 150);
        assert_eq!(global.phases[2].name, "lc1_burst");
        assert!(global.phases[2].lc_pressure);
        assert_eq!(global.phases[2].lc_rate_qps, Some(69_000.0));
        assert_eq!(global.phases[5].name, "lc2_burst");
        assert!(global.phases[5].lc_pressure);
        assert_eq!(global.phases[5].lc_rate_qps, Some(35_000.0));

        let memcached = s.vms.iter().find(|vm| vm.id == "lc_memcached").unwrap();
        let webserver = s.vms.iter().find(|vm| vm.id == "lc_webserver").unwrap();
        let memcached_plan = s.effective_phase_plan_for_vm(memcached);
        let webserver_plan = s.effective_phase_plan_for_vm(webserver);
        assert_eq!(memcached_plan.phases[2].lc_rate_qps, Some(64_000.0));
        assert_eq!(webserver_plan.phases[2].lc_rate_qps, Some(5_000.0));
        assert_eq!(memcached_plan.phases[5].lc_rate_qps, Some(5_000.0));
        assert_eq!(webserver_plan.phases[5].lc_rate_qps, Some(30_000.0));
    }

    #[test]
    fn vm_guest_env_map_parses_and_validates() {
        let json = r#"{
          "schema_version": 1,
          "name": "env-smoke",
          "description": "",
          "duration_s": 1,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/env-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 128,
              "env": {
                "HYPERFLUX_PACKET_SOFTIRQ_WORKERS": "1",
                "HYPERFLUX_NET_PROFILE": "1"
              },
              "workload": "lc_microservice",
              "compute_us": 100,
              "slo_p99_us": 500,
              "load": { "shape": "poisson", "mean_qps": 10.0, "seed": 1 }
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 32,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": false,
            "emit_harvest_events": false
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("env scenario parses");
        s.validate().expect("env scenario validates");
        assert_eq!(
            s.vms[0].env.get("HYPERFLUX_PACKET_SOFTIRQ_WORKERS"),
            Some(&"1".to_string())
        );
        assert!(s.vms[1].env.is_empty());
    }

    #[test]
    fn vm_guest_env_rejects_empty_key() {
        let json = r#"{
          "schema_version": 1,
          "name": "env-bad",
          "description": "",
          "duration_s": 1,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/env-bad",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 128,
              "env": { "": "1" },
              "workload": "lc_microservice",
              "compute_us": 100,
              "slo_p99_us": 500,
              "load": { "shape": "poisson", "mean_qps": 10.0, "seed": 1 }
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 32,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": false,
            "emit_harvest_events": false
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("env scenario parses");
        let err = s.validate().expect_err("empty env key must fail");
        assert!(err.to_string().contains("guest env key must not be empty"));
    }

    #[test]
    fn short_query_parses() {
        let s: Scenario = serde_json::from_str(SHORT_QUERY).expect("short-query JSON must parse");
        s.validate().expect("short-query must validate");
        assert_eq!(s.name, "colocation-canonical-short-query");
        assert_eq!(s.duration_s, 30);
        let be = s.vms.iter().find(|v| v.id == "be").expect("be VM");
        match &be.workload {
            WorkloadKind::TpchContinuous { mode, .. } => {
                assert_eq!(*mode, TpchContinuousMode::QueryBarrier);
            }
            _ => panic!("be VM must be tpch_continuous"),
        }
    }

    #[test]
    fn large_phase_query_parses_and_builds_measured_windows() {
        let s: Scenario =
            serde_json::from_str(LARGE_PHASE_QUERY).expect("large phase JSON must parse");
        s.validate().expect("large phase must validate");
        assert_eq!(s.duration_s, 42);
        let plan = s.effective_phase_plan();
        assert_eq!(plan.total_duration_s, 42);
        assert_eq!(plan.phases.len(), 6);
        assert_eq!(plan.phases[0].name, "warmup_low");
        assert!(!plan.phases[0].measured);
        assert_eq!(plan.phases[3].name, "pre");
        assert!(plan.phases[3].measured);
        assert_eq!(plan.phases[4].name, "burst");
        assert!(plan.phases[4].lc_pressure);
        assert_eq!(plan.phases[5].end_offset_ns, 42_000_000_000);
    }

    #[test]
    fn large_phase_pattern_c_parses_with_pipeline_defaults() {
        let s: Scenario =
            serde_json::from_str(LARGE_PHASE_PATTERN_C).expect("pattern-c JSON must parse");
        s.validate().expect("pattern-c large phase must validate");
        assert_eq!(s.lc_pattern, LcPattern::C);
        let lc = s.vms.iter().find(|v| v.id == "lc").expect("lc VM");
        match &lc.workload {
            WorkloadKind::LcMicroservice {
                driver_concurrency,
                pipeline_window_per_connection,
                ..
            } => {
                assert_eq!(*driver_concurrency, 4);
                assert_eq!(*pipeline_window_per_connection, 16);
            }
            _ => panic!("lc VM must be lc_microservice"),
        }
    }

    #[test]
    fn lc_pattern_c_targets_lc_c() {
        assert_eq!(LcPattern::C.target(), "lc_c");
    }

    #[test]
    fn tpch_continuous_mode_defaults_to_partition_scan() {
        let s: Scenario = serde_json::from_str(SHORT).expect("short parses");
        let be = s.vms.iter().find(|v| v.id == "be").expect("be VM");
        match &be.workload {
            WorkloadKind::TpchContinuous { mode, .. } => {
                assert_eq!(*mode, TpchContinuousMode::PartitionScan);
            }
            _ => panic!("be VM must be tpch_continuous"),
        }
    }

    #[test]
    fn tpch_lc_parses_as_open_loop_latency_critical() {
        let json = r#"{
          "schema_version": 1,
          "name": "tpch-lc-open-loop-smoke",
          "description": "tpch q1 as the measured LC VM",
          "duration_s": 30,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/tpch-lc-open-loop-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 8,
              "memory_mb": 1024,
              "guaranteed_cores": 4,
              "spinning_vcpus": 0,
              "guest_elf": "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1",
              "workload": "tpch_lc",
              "query": "q1",
              "sf": 0.01,
              "dataset_dir_override": null,
              "connections": 4,
              "seed": 7,
              "load": {
                "shape": "phased_step_function",
                "seed": 7,
                "phases": [
                  { "name": "prime", "duration_s": 5, "rate_qps": 25, "measured": false, "lc_pressure": false },
                  { "name": "drain", "duration_s": 5, "rate_qps": 0, "measured": false, "lc_pressure": false },
                  { "name": "measure", "duration_s": 10, "rate_qps": 100, "measured": true, "lc_pressure": true },
                  { "name": "cooldown", "duration_s": 10, "rate_qps": 0, "measured": false, "lc_pressure": false }
                ]
              }
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 8,
              "memory_mb": 512,
              "guaranteed_cores": 0,
              "spinning_vcpus": 0,
              "guest_elf": "hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux",
              "workload": "x264_be"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("tpch_lc JSON must parse");
        s.validate().expect("tpch_lc scenario must validate");
        let lc = s.vms.iter().find(|v| v.id == "lc").expect("lc VM");
        match &lc.workload {
            WorkloadKind::TpchLc {
                query,
                sf,
                connections,
                load,
                ..
            } => {
                assert_eq!(*query, TpchQuery::Q1);
                assert_eq!(*sf, 0.01);
                assert_eq!(*connections, 4);
                match load {
                    LoadShape::PhasedStepFunction { phases, .. } => {
                        assert_eq!(phases[2].name, "measure");
                        assert!(phases[2].lc_pressure);
                    }
                    other => panic!("expected phased load, got {other:?}"),
                }
            }
            _ => panic!("lc VM must be tpch_lc"),
        }
    }

    #[test]
    fn rejects_tpch_continuous_as_latency_critical() {
        let json = r#"{
          "schema_version": 1,
          "name": "tpch-lc-smoke",
          "description": "tpch continuous as the measured LC VM",
          "duration_s": 3,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/tpch-lc-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 8,
              "memory_mb": 1024,
              "guaranteed_cores": 4,
              "spinning_vcpus": 0,
              "guest_elf": "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1_continuous",
              "workload": "tpch_continuous",
              "mode": "query_barrier",
              "queries": ["q1"],
              "sf": 0.01,
              "dataset_dir_override": null
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 8,
              "memory_mb": 1024,
              "guaranteed_cores": 0,
              "spinning_vcpus": 0,
              "guest_elf": "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/tpch_q1_continuous",
              "workload": "tpch_continuous",
              "mode": "query_barrier",
              "queries": ["q1"],
              "sf": 0.01,
              "dataset_dir_override": null
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": true,
            "emit_harvest_events": true
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("tpch lc JSON must parse");
        let err = s.validate().expect_err("tpch continuous LC must fail");
        match err {
            ScenarioError::Validation { key, reason } => {
                assert!(key.contains("workload"));
                assert!(reason.contains("closed-loop BE donor"));
            }
            _ => panic!("expected Validation error"),
        }
    }

    #[test]
    fn rejects_step_sum_mismatch() {
        let mut s: Scenario = serde_json::from_str(SHORT).unwrap();
        // Corrupt t_low_pre_s to break invariant 3.
        if let WorkloadKind::LcMicroservice { load, .. } = &mut s.vms[0].workload {
            if let LoadShape::StepFunction { t_low_pre_s, .. } = load {
                *t_low_pre_s += 1;
            }
        }
        let err = s.validate().unwrap_err();
        match err {
            ScenarioError::Validation { key, .. } => assert!(key.contains("load")),
            _ => panic!("expected Validation error"),
        }
    }

    #[test]
    fn phased_step_rejects_bad_phase_shapes() {
        let mut duplicate: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        let WorkloadKind::LcMicroservice { load, .. } = &mut duplicate.vms[0].workload else {
            panic!("lc workload");
        };
        let LoadShape::PhasedStepFunction { phases, .. } = load else {
            panic!("phased load");
        };
        phases[1].name = phases[0].name.clone();
        assert!(duplicate.validate().is_err());

        let mut zero_duration: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        let WorkloadKind::LcMicroservice { load, .. } = &mut zero_duration.vms[0].workload else {
            panic!("lc workload");
        };
        let LoadShape::PhasedStepFunction { phases, .. } = load else {
            panic!("phased load");
        };
        phases[0].duration_s = 0;
        assert!(zero_duration.validate().is_err());

        let mut bad_total: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        let WorkloadKind::LcMicroservice { load, .. } = &mut bad_total.vms[0].workload else {
            panic!("lc workload");
        };
        let LoadShape::PhasedStepFunction { phases, .. } = load else {
            panic!("phased load");
        };
        phases[0].duration_s += 1;
        assert!(bad_total.validate().is_err());

        let mut bad_rate: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        let WorkloadKind::LcMicroservice { load, .. } = &mut bad_rate.vms[0].workload else {
            panic!("lc workload");
        };
        let LoadShape::PhasedStepFunction { phases, .. } = load else {
            panic!("phased load");
        };
        phases[0].rate_qps = -1.0;
        assert!(bad_rate.validate().is_err());
    }

    #[test]
    fn phased_step_allows_unmeasured_zero_rate_drain_only() {
        let mut s: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        s.name = "generic-phased".to_string();
        {
            let WorkloadKind::LcMicroservice { load, .. } = &mut s.vms[0].workload else {
                panic!("lc workload");
            };
            let LoadShape::PhasedStepFunction { phases, .. } = load else {
                panic!("phased load");
            };
            phases[0].rate_qps = 0.0;
            phases[0].measured = false;
            phases[0].lc_pressure = false;
        }
        s.validate()
            .expect("unmeasured zero-rate drain phases should validate");

        {
            let WorkloadKind::LcMicroservice { load, .. } = &mut s.vms[0].workload else {
                panic!("lc workload");
            };
            let LoadShape::PhasedStepFunction { phases, .. } = load else {
                panic!("phased load");
            };
            phases[0].measured = true;
        }
        assert!(s.validate().is_err());
    }

    #[test]
    fn canonical_phased_requires_one_measured_pressure_phase_but_generic_does_not() {
        let mut s: Scenario = serde_json::from_str(LARGE_PHASE_QUERY).unwrap();
        let WorkloadKind::LcMicroservice { load, .. } = &mut s.vms[0].workload else {
            panic!("lc workload");
        };
        let LoadShape::PhasedStepFunction { phases, .. } = load else {
            panic!("phased load");
        };
        for phase in phases {
            phase.lc_pressure = false;
        }
        assert!(s.validate().is_err());

        s.name = "generic-phased".to_string();
        s.validate()
            .expect("generic phased scenarios may omit pressure marker");
    }

    #[test]
    fn rejects_missing_lc() {
        let mut s: Scenario = serde_json::from_str(SHORT).unwrap();
        s.vms.remove(0); // drop the lc VM
        let err = s.validate().unwrap_err();
        match err {
            ScenarioError::Validation { key, .. } => assert!(key.contains("role")),
            _ => panic!("expected Validation error"),
        }
    }

    #[test]
    fn rejects_duplicate_ids() {
        let mut s: Scenario = serde_json::from_str(SHORT).unwrap();
        s.vms[1].id = s.vms[0].id.clone();
        let err = s.validate().unwrap_err();
        match err {
            ScenarioError::Validation { key, .. } => assert!(key.contains("id")),
            _ => panic!("expected Validation error"),
        }
    }

    // Tests for `guaranteed_cores` field semantics.

    /// The canonical-short scenario ships with explicit `guaranteed_cores`
    /// — LC sized to `vcpus_max`, BE pinned to 0. The
    /// orchestrator plumbing (`eval/scenarios/src/orchestrator.rs`)
    /// still applies priority-based defaults when the field is omitted,
    /// which is covered by the separate "omit" sub-case below.
    #[test]
    fn test_vmspec_guaranteed_cores_defaults() {
        let s: Scenario = serde_json::from_str(SHORT).expect("short parses");
        let lc = s
            .vms
            .iter()
            .find(|v| v.role == VmRole::LatencyCritical)
            .expect("short has an LC VM");
        assert_eq!(
            lc.guaranteed_cores,
            Some(lc.vcpus_max),
            "canonical-short LC is sized to vcpus_max"
        );
        for be in s.vms.iter().filter(|v| v.role == VmRole::BestEffort) {
            assert_eq!(be.guaranteed_cores, Some(0), "BE VM {} pinned to 0", be.id);
        }

        // Omitting the field still parses; default synthesis occurs at
        // the orchestrator plumbing boundary, not in the schema.
        let omit_json = r#"{
          "schema_version": 1,
          "name": "omit",
          "description": "",
          "duration_s": 1,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/omit",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 4,
              "memory_mb": 32,
              "workload": "lc_microservice",
              "compute_us": 100,
              "slo_p99_us": 500,
              "load": { "shape": "poisson", "mean_qps": 10.0, "seed": 1 }
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 2,
              "memory_mb": 32,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": false,
            "emit_harvest_events": false
          }
        }"#;
        let s2: Scenario = serde_json::from_str(omit_json).expect("omit parses");
        s2.validate().expect("omit validates");
        assert_eq!(s2.vms[0].guaranteed_cores, None);
        assert_eq!(s2.vms[1].guaranteed_cores, None);
    }

    /// Override smoke test: explicit value
    /// honored end-to-end through JSON → VmConfig deserialization.
    #[test]
    fn test_vmspec_guaranteed_cores_override() {
        let json = r#"{
          "schema_version": 1,
          "name": "override-smoke",
          "description": "",
          "duration_s": 1,
          "actuation_mode": "kflux",
          "lc_pattern": "a",
          "snapshot_root": "results/override-smoke",
          "vms": [
            {
              "id": "lc",
              "role": "latency_critical",
              "vcpus_max": 8,
              "memory_mb": 64,
              "guaranteed_cores": 6,
              "workload": "lc_microservice",
              "compute_us": 1000,
              "slo_p99_us": 5000,
              "load": {
                "shape": "poisson",
                "mean_qps": 100.0,
                "seed": 1
              }
            },
            {
              "id": "be",
              "role": "best_effort",
              "vcpus_max": 4,
              "memory_mb": 32,
              "guaranteed_cores": 0,
              "workload": "adversarial_donor",
              "variant": "compute_bound"
            }
          ],
          "telemetry": {
            "file_name": "telemetry.jsonl",
            "emit_workload_metrics": false,
            "emit_harvest_events": false
          }
        }"#;
        let s: Scenario = serde_json::from_str(json).expect("override scenario parses");
        s.validate().expect("override scenario validates");
        assert_eq!(s.vms[0].guaranteed_cores, Some(6));
        assert_eq!(s.vms[1].guaranteed_cores, Some(0));
    }

    /// `guaranteed_cores > vcpus_max` → `ScenarioError::Validation`
    /// (rule 9). Caught before the daemon's first-start reserve.
    #[test]
    fn test_vmspec_guaranteed_cores_validation_rejects_overflow() {
        let mut s: Scenario = serde_json::from_str(SHORT).expect("short parses");
        // LC has vcpus_max = 8 in canonical-short.
        s.vms[0].guaranteed_cores = Some(9);
        let err = s.validate().expect_err("9 > 8 must be rejected");
        match err {
            ScenarioError::Validation { key, reason } => {
                assert!(key.contains("guaranteed_cores"), "key: {}", key);
                assert!(reason.contains("exceeds vcpus_max"), "reason: {}", reason);
            }
            other => panic!("expected Validation, got {:?}", other),
        }
    }

    /// Additional Rule 10 guard: ∑ guaranteed_cores > managed-core limit
    /// is rejected. Uses explicit overrides to keep the trigger tight.
    #[test]
    fn test_vmspec_guaranteed_cores_validation_rejects_sum_overflow() {
        let mut s: Scenario = serde_json::from_str(SHORT).expect("short parses");
        // Set LC to its vcpus_max (8) and flip both BE VMs to LC-sized
        // overrides so the sum blows past MANAGED_CORE_LIMIT_DEFAULT = 16.
        s.vms[0].guaranteed_cores = Some(8);
        s.vms[1].guaranteed_cores = Some(4);
        s.vms[2].guaranteed_cores = Some(2);
        // 8 + 4 + 2 = 14, under the limit → should still validate.
        s.validate().expect("sum 14 ≤ 16 validates");
        // Now push over the limit.
        s.vms[1].guaranteed_cores = Some(4);
        s.vms[0].guaranteed_cores = Some(8);
        s.vms[2].guaranteed_cores = Some(2);
        // Combined with a synthetic 4th LC-sized override surrogate: we
        // instead just raise one VM past what vcpus_max allows to hit the
        // per-VM rule first. The sum-rule fires when we expand vcpus_max.
        s.vms[0].vcpus_max = 16;
        s.vms[0].guaranteed_cores = Some(16);
        s.vms[1].vcpus_max = 4;
        s.vms[1].guaranteed_cores = Some(4);
        s.vms[2].guaranteed_cores = Some(0);
        let err = s.validate().expect_err("16 + 4 = 20 > 16 must be rejected");
        match err {
            ScenarioError::Validation { key, reason } => {
                assert_eq!(key, "vms[*].guaranteed_cores");
                assert!(reason.contains("sum"), "reason: {}", reason);
            }
            other => panic!("expected Validation, got {:?}", other),
        }
    }
}
