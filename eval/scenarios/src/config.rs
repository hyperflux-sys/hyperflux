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

use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Supported schema version for this crate. Bumping is an
/// additive-breaking event: old parsers reject new values.
pub const SUPPORTED_SCHEMA_VERSION: u32 = 1;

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
    },
    TpchContinuous {
        queries: Vec<TpchQuery>,
        sf: f64,
        dataset_dir_override: Option<PathBuf>,
    },
    AdversarialDonor {
        variant: AdversarialVariant,
    },
}

/// Serde default for `LcMicroservice::driver_concurrency` — see the field
/// doc for why N = 8 is the baseline (matches the 8 vCPU guest ceiling
/// so a fully-harvested LC can be exactly saturated by the driver).
fn default_driver_concurrency() -> u32 {
    8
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LcPattern {
    A,
    B,
}

impl LcPattern {
    /// Discriminator used when routing `WorkloadMetric.target`.
    pub fn target(self) -> &'static str {
        match self {
            Self::A => "lc_a",
            Self::B => "lc_b",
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
}

/// `telemetry` block in the scenario JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    pub file_name: String,
    pub emit_workload_metrics: bool,
    pub emit_harvest_events: bool,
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
                write!(f, "failed to read scenario file {}: {}", path.display(), source)
            }
            Self::Parse { path, source } => {
                write!(f, "failed to parse scenario JSON {}: {}", path.display(), source)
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
        let scenario: Self = serde_json::from_slice(&bytes).map_err(|source| ScenarioError::Parse {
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

        // Rule 6: exactly one lc_microservice VM per scenario (colocation
        // single-LC analysis assumption).
        let lc_count = self
            .vms
            .iter()
            .filter(|v| matches!(v.workload, WorkloadKind::LcMicroservice { .. }))
            .count();
        if lc_count != 1 {
            return Err(ScenarioError::Validation {
                key: "vms[*].workload".into(),
                reason: format!(
                    "expected exactly 1 lc_microservice VM, found {} (single-LC analysis)",
                    lc_count
                ),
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
                        if !(*mean_qps > 0.0) {
                            return Err(ScenarioError::Validation {
                                key: format!("vms[id={}].load", vm.id),
                                reason: format!("poisson mean_qps ({}) must be > 0", mean_qps),
                            });
                        }
                    }
                },
                WorkloadKind::TpchContinuous { queries, sf, .. } => {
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
                WorkloadKind::AdversarialDonor { .. } => {}
            }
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
    fn rejects_missing_lc() {
        let mut s: Scenario = serde_json::from_str(SHORT).unwrap();
        s.vms.remove(0); // drop the lc VM
        let err = s.validate().unwrap_err();
        match err {
            ScenarioError::Validation { key, .. } => assert!(key.contains("workload")),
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
}
