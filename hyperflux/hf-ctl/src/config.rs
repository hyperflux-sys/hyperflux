//! TOML configuration file support for hf-ctl.
//!
//! Supports two formats:
//! - **Single-VM** (bare fields): `max_cores = 4` ...
//! - **Multi-VM** (`[[vm]]` array): `[[vm]]\nmax_cores = 4` ...
//!
//! Detection logic: try multi-VM first, fall back to single-VM.

use std::path::{Path, PathBuf};

use serde::Deserialize;

fn default_priority() -> String {
    "best-effort".to_string()
}

/// A single VM specification from a TOML config file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VmSpec {
    pub max_cores: usize,
    pub memory: usize,
    pub elf: PathBuf,
    #[serde(default = "default_priority")]
    pub priority: String,
    #[serde(default)]
    pub guaranteed_cores: usize,
}

/// Multi-VM config wrapper.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MultiVmConfig {
    vm: Vec<VmSpec>,
}

/// Load VM specifications from a TOML file.
///
/// Auto-detects single-VM vs multi-VM format.
pub fn load_config(path: &Path) -> Result<Vec<VmSpec>, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read config file '{}': {e}", path.display()))?;

    parse_config(&content)
}

/// Normalize a user-facing priority string to the wire-format expected by
/// the Fluxion daemon (`latency_critical` / `best_effort`).
fn normalize_priority(input: &str) -> Result<String, String> {
    match input {
        "latency-critical" | "latency_critical" | "lc" => Ok("latency_critical".to_string()),
        "best-effort" | "best_effort" | "be" => Ok("best_effort".to_string()),
        other => Err(format!(
            "invalid priority '{}': expected 'latency-critical' or 'best-effort'",
            other
        )),
    }
}

/// Parse TOML content into VM specifications.
fn parse_config(content: &str) -> Result<Vec<VmSpec>, String> {
    // Try multi-VM format first (has [[vm]] array)
    if let Ok(multi) = toml::from_str::<MultiVmConfig>(content) {
        if multi.vm.is_empty() {
            return Err("multi-VM config has no [[vm]] entries".to_string());
        }
        let mut specs = multi.vm;
        for spec in &mut specs {
            spec.priority = normalize_priority(&spec.priority)?;
        }
        return Ok(specs);
    }

    // Fall back to single-VM format (bare fields)
    let mut spec: VmSpec =
        toml::from_str(content).map_err(|e| format!("failed to parse TOML config: {e}"))?;
    spec.priority = normalize_priority(&spec.priority)?;
    Ok(vec![spec])
}

/// Merge CLI overrides onto a VmSpec (CLI wins where provided).
pub fn merge_cli_overrides(
    spec: &mut VmSpec,
    max_cores: Option<usize>,
    memory: Option<usize>,
    elf: Option<&Path>,
    priority: Option<&str>,
    guaranteed_cores: Option<usize>,
) {
    if let Some(mc) = max_cores {
        spec.max_cores = mc;
    }
    if let Some(mem) = memory {
        spec.memory = mem;
    }
    if let Some(e) = elf {
        spec.elf = e.to_path_buf();
    }
    if let Some(p) = priority {
        spec.priority = p.to_string();
    }
    if let Some(gc) = guaranteed_cores {
        spec.guaranteed_cores = gc;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_single_vm_config() {
        let toml = r#"
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
priority = "latency-critical"
guaranteed_cores = 1
"#;
        let specs = parse_config(toml).expect("parse single VM");
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].max_cores, 4);
        assert_eq!(specs[0].memory, 256);
        assert_eq!(specs[0].priority, "latency_critical");
        assert_eq!(specs[0].guaranteed_cores, 1);
    }

    #[test]
    fn test_parse_multi_vm_config() {
        let toml = r#"
[[vm]]
max_cores = 4
memory = 256
elf = "app_a"
priority = "latency-critical"
guaranteed_cores = 1

[[vm]]
max_cores = 2
memory = 128
elf = "app_b"
"#;
        let specs = parse_config(toml).expect("parse multi VM");
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].max_cores, 4);
        assert_eq!(specs[0].priority, "latency_critical");
        assert_eq!(specs[0].guaranteed_cores, 1);
        assert_eq!(specs[1].max_cores, 2);
        assert_eq!(specs[1].priority, "best_effort"); // default
        assert_eq!(specs[1].guaranteed_cores, 0); // default
    }

    #[test]
    fn test_single_vm_defaults() {
        let toml = r#"
max_cores = 1
memory = 64
elf = "app"
"#;
        let specs = parse_config(toml).expect("parse defaults");
        assert_eq!(specs[0].priority, "best_effort");
        assert_eq!(specs[0].guaranteed_cores, 0);
    }

    #[test]
    fn test_merge_cli_overrides() {
        let mut spec = VmSpec {
            max_cores: 2,
            memory: 128,
            elf: PathBuf::from("original"),
            priority: "best-effort".to_string(),
            guaranteed_cores: 0,
        };

        merge_cli_overrides(
            &mut spec,
            Some(4),
            None,
            Some(Path::new("override.elf")),
            Some("latency-critical"),
            Some(1),
        );

        assert_eq!(spec.max_cores, 4);
        assert_eq!(spec.memory, 128); // unchanged
        assert_eq!(spec.elf, PathBuf::from("override.elf"));
        assert_eq!(spec.priority, "latency-critical"); // merge_cli_overrides passes through raw value
        assert_eq!(spec.guaranteed_cores, 1);
    }

    #[test]
    fn test_parse_rejects_empty_multi_vm() {
        let toml = r#"
vm = []
"#;
        assert!(parse_config(toml).is_err());
    }

    #[test]
    fn test_parse_rejects_removed_boot_core_fields() {
        let toml = r#"
max_cores = 1
memory = 64
elf = "app"
initial_cores = 1
"#;
        let err = parse_config(toml).expect_err("initial_cores must be rejected");
        assert!(
            err.contains("initial_cores"),
            "unexpected error for initial_cores: {err}"
        );

        let toml = r#"
max_cores = 1
memory = 64
elf = "app"
autostart = true
"#;
        let err = parse_config(toml).expect_err("autostart must be rejected");
        assert!(err.contains("autostart"), "unexpected error: {err}");
    }
}
