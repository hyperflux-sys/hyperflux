//! TOML configuration file support for hf-ctl.
//!
//! Supports two formats:
//! - **Single-VM** (bare fields): `max_cores = 4` ...
//! - **Multi-VM** (`[[vm]]` array): `[[vm]]\nmax_cores = 4` ...
//!
//! Detection logic: try multi-VM first, fall back to single-VM.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

fn default_priority() -> String {
    "best-effort".to_string()
}

fn default_net_mtu() -> u16 {
    1500
}

fn default_net_jumbo_frame() -> String {
    "auto".to_string()
}

/// A single VM specification from a TOML config file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VmSpec {
    #[serde(default)]
    pub name: Option<String>,
    /// Normally omitted so Fluxion generates a UUID. Restore and migration
    /// configs may supply the persistent identity explicitly.
    #[serde(default)]
    pub uuid: Option<Uuid>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub max_cores: usize,
    pub memory: usize,
    pub elf: PathBuf,
    #[serde(default)]
    pub env: Vec<(String, String)>,
    #[serde(default = "default_priority")]
    pub priority: String,
    #[serde(default)]
    pub guaranteed_cores: usize,
    #[serde(default)]
    pub spinning_vcpus: usize,
    #[serde(default)]
    pub time_slice_us: Option<u64>,
    #[serde(default)]
    pub allowed_cores: Option<String>,
    #[serde(default)]
    pub attached_dirs: Vec<AttachedDirSpec>,
    #[serde(default)]
    pub net: Option<NetSpec>,
}

/// Host directory exposed to the guest through Fluxion's attached_dir subsystem.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AttachedDirSpec {
    pub label: String,
    pub host_path: PathBuf,
}

/// Guest network identity for Packet mode.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NetSpec {
    #[serde(default = "default_net_mode")]
    pub mode: String,
    pub ipv4: Option<String>,
    pub netmask: Option<String>,
    pub gateway: Option<String>,
    pub mac: Option<String>,
    #[serde(default = "default_net_mtu")]
    pub mtu: u16,
    #[serde(default = "default_net_jumbo_frame")]
    pub jumbo_frame: String,
}

fn default_net_mode() -> String {
    "packet".to_string()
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
    let abs_path = absolute_config_path(path)?;
    let content = std::fs::read_to_string(&abs_path)
        .map_err(|e| format!("failed to read config file '{}': {e}", path.display()))?;

    let mut specs = parse_config(&content)?;
    if let Some(base_dir) = abs_path.parent() {
        resolve_config_relative_paths(&mut specs, base_dir);
    }
    Ok(specs)
}

fn absolute_config_path(path: &Path) -> Result<PathBuf, String> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        let cwd = std::env::current_dir()
            .map_err(|e| format!("failed to resolve current working directory: {e}"))?;
        Ok(cwd.join(path))
    }
}

fn resolve_config_relative_paths(specs: &mut [VmSpec], base_dir: &Path) {
    for spec in specs {
        spec.elf = resolve_config_relative_path(base_dir, &spec.elf);
        for attached in &mut spec.attached_dirs {
            attached.host_path = resolve_config_relative_path(base_dir, &attached.host_path);
        }
    }
}

fn resolve_config_relative_path(base_dir: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
    }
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

fn normalize_net_mode(input: &str) -> Result<String, String> {
    match input {
        "packet" => Ok("packet".to_string()),
        "disabled" | "none" | "off" => Ok("disabled".to_string()),
        other => Err(format!(
            "invalid net.mode '{}': expected 'packet' or 'disabled'",
            other
        )),
    }
}

fn normalize_net_jumbo_frame(input: &str) -> Result<String, String> {
    match input {
        "auto" => Ok("auto".to_string()),
        "enabled" | "enable" | "allow" | "allowed" => Ok("enabled".to_string()),
        "disabled" | "disable" | "deny" | "denied" => Ok("disabled".to_string()),
        other => Err(format!(
            "invalid net.jumbo_frame '{}': expected 'auto', 'enabled', or 'disabled'",
            other
        )),
    }
}

fn normalize_net(spec: &mut VmSpec) -> Result<(), String> {
    if let Some(net) = &mut spec.net {
        net.mode = normalize_net_mode(&net.mode)?;
        net.jumbo_frame = normalize_net_jumbo_frame(&net.jumbo_frame)?;
    }
    Ok(())
}

pub fn validate_vm_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("VM name must not be empty".to_string());
    }
    if name.len() > 64 {
        return Err("VM name must be at most 64 bytes".to_string());
    }
    if !name.is_ascii() {
        return Err("VM name must contain only ASCII characters".to_string());
    }
    if name.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err("VM name must not be purely numeric".to_string());
    }

    let mut bytes = name.bytes();
    let first = bytes.next().expect("nonempty name checked above");
    if !first.is_ascii_alphanumeric() {
        return Err("VM name must start with an ASCII letter or digit".to_string());
    }
    if !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')) {
        return Err(
            "VM name may contain only ASCII letters, digits, '-', '_', and '.'".to_string(),
        );
    }

    Ok(())
}

pub fn validate_vm_labels(labels: &BTreeMap<String, String>) -> Result<(), String> {
    if labels.len() > 64 {
        return Err("a VM may have at most 64 labels".to_string());
    }
    for (key, value) in labels {
        if key.is_empty() || key.len() > 64 {
            return Err("VM label keys must contain 1-64 bytes".to_string());
        }
        if !key.is_ascii()
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(format!(
                "VM label key '{key}' may contain only ASCII letters, digits, '-', '_', and '.'"
            ));
        }
        if value.len() > 256 || value.chars().any(char::is_control) {
            return Err(format!(
                "VM label value for '{key}' must be at most 256 bytes and contain no control characters"
            ));
        }
    }
    Ok(())
}

fn normalize_specs(specs: &mut [VmSpec]) -> Result<(), String> {
    let mut names = HashSet::new();
    let mut uuids = HashSet::new();
    for spec in specs {
        if let Some(name) = spec.name.as_ref() {
            validate_vm_name(name)?;
            if !names.insert(name.clone()) {
                return Err(format!("duplicate VM name '{name}'"));
            }
        }
        if let Some(uuid) = spec.uuid {
            if uuid.is_nil() {
                return Err("VM UUID must not be nil".to_string());
            }
            if !uuids.insert(uuid) {
                return Err(format!("duplicate VM UUID '{uuid}'"));
            }
        }
        validate_vm_labels(&spec.labels)?;
        spec.priority = normalize_priority(&spec.priority)?;
        normalize_net(spec)?;
    }
    Ok(())
}

/// Parse TOML content into VM specifications.
fn parse_config(content: &str) -> Result<Vec<VmSpec>, String> {
    // Try multi-VM format first (has [[vm]] array)
    if let Ok(multi) = toml::from_str::<MultiVmConfig>(content) {
        if multi.vm.is_empty() {
            return Err("multi-VM config has no [[vm]] entries".to_string());
        }
        let mut specs = multi.vm;
        normalize_specs(&mut specs)?;
        return Ok(specs);
    }

    // Fall back to single-VM format (bare fields)
    let mut spec: VmSpec =
        toml::from_str(content).map_err(|e| format!("failed to parse TOML config: {e}"))?;
    normalize_specs(std::slice::from_mut(&mut spec))?;
    Ok(vec![spec])
}

/// Merge CLI overrides onto a VmSpec (CLI wins where provided).
#[allow(clippy::too_many_arguments)]
pub fn merge_cli_overrides(
    spec: &mut VmSpec,
    name: Option<&str>,
    uuid: Option<Uuid>,
    labels: Option<BTreeMap<String, String>>,
    max_cores: Option<usize>,
    memory: Option<usize>,
    elf: Option<&Path>,
    env: Option<Vec<(String, String)>>,
    priority: Option<&str>,
    guaranteed_cores: Option<usize>,
    spinning_vcpus: Option<usize>,
    time_slice_us: Option<u64>,
    allowed_cores: Option<String>,
    attached_dirs: Option<Vec<AttachedDirSpec>>,
    net: Option<NetSpec>,
) {
    if let Some(name) = name {
        spec.name = Some(name.to_string());
    }
    if let Some(uuid) = uuid {
        spec.uuid = Some(uuid);
    }
    if let Some(labels) = labels {
        spec.labels = labels;
    }
    if let Some(mc) = max_cores {
        spec.max_cores = mc;
    }
    if let Some(mem) = memory {
        spec.memory = mem;
    }
    if let Some(e) = elf {
        spec.elf = e.to_path_buf();
    }
    if let Some(env) = env {
        spec.env = env;
    }
    if let Some(p) = priority {
        spec.priority = p.to_string();
    }
    if let Some(gc) = guaranteed_cores {
        spec.guaranteed_cores = gc;
    }
    if let Some(spin) = spinning_vcpus {
        spec.spinning_vcpus = spin;
    }
    if time_slice_us.is_some() {
        spec.time_slice_us = time_slice_us;
    }
    if let Some(cores) = allowed_cores {
        spec.allowed_cores = Some(cores);
    }
    if let Some(dirs) = attached_dirs {
        spec.attached_dirs = dirs;
    }
    if let Some(net) = net {
        spec.net = Some(net);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_single_vm_config() {
        let toml = r#"
name = "app"
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
env = [["MODE", "bench"]]
priority = "latency-critical"
guaranteed_cores = 1
spinning_vcpus = 2
time_slice_us = 0
allowed_cores = "1-4,7"
"#;
        let specs = parse_config(toml).expect("parse single VM");
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name.as_deref(), Some("app"));
        assert_eq!(specs[0].max_cores, 4);
        assert_eq!(specs[0].memory, 256);
        assert_eq!(
            specs[0].env,
            vec![("MODE".to_string(), "bench".to_string())]
        );
        assert_eq!(specs[0].priority, "latency_critical");
        assert_eq!(specs[0].guaranteed_cores, 1);
        assert_eq!(specs[0].spinning_vcpus, 2);
        assert_eq!(specs[0].time_slice_us, Some(0));
        assert_eq!(specs[0].allowed_cores.as_deref(), Some("1-4,7"));
        assert!(specs[0].attached_dirs.is_empty());
        assert!(specs[0].net.is_none());
    }

    #[test]
    fn test_parse_multi_vm_config() {
        let toml = r#"
[[vm]]
name = "app-a"
max_cores = 4
memory = 256
elf = "app_a"
priority = "latency-critical"
guaranteed_cores = 1
spinning_vcpus = 2
allowed_cores = "1-4"
attached_dirs = [{ label = "config", host_path = "/tmp/app-a-config" }]

[[vm]]
name = "app-b"
max_cores = 2
memory = 128
elf = "app_b"
"#;
        let specs = parse_config(toml).expect("parse multi VM");
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].name.as_deref(), Some("app-a"));
        assert_eq!(specs[0].max_cores, 4);
        assert_eq!(specs[0].priority, "latency_critical");
        assert_eq!(specs[0].guaranteed_cores, 1);
        assert_eq!(specs[0].spinning_vcpus, 2);
        assert_eq!(specs[0].allowed_cores.as_deref(), Some("1-4"));
        assert_eq!(specs[0].attached_dirs.len(), 1);
        assert_eq!(specs[0].attached_dirs[0].label, "config");
        assert_eq!(
            specs[0].attached_dirs[0].host_path,
            PathBuf::from("/tmp/app-a-config")
        );
        assert_eq!(specs[1].max_cores, 2);
        assert_eq!(specs[1].name.as_deref(), Some("app-b"));
        assert!(specs[1].env.is_empty());
        assert_eq!(specs[1].priority, "best_effort"); // default
        assert_eq!(specs[1].guaranteed_cores, 0); // default
        assert_eq!(specs[1].spinning_vcpus, 0); // default
        assert_eq!(specs[1].time_slice_us, None);
        assert_eq!(specs[1].allowed_cores, None);
        assert!(specs[1].attached_dirs.is_empty());
    }

    #[test]
    fn test_single_vm_defaults() {
        let toml = r#"
name = "app"
max_cores = 1
memory = 64
elf = "app"
"#;
        let specs = parse_config(toml).expect("parse defaults");
        assert_eq!(specs[0].priority, "best_effort");
        assert_eq!(specs[0].guaranteed_cores, 0);
        assert_eq!(specs[0].spinning_vcpus, 0);
        assert_eq!(specs[0].allowed_cores, None);
    }

    #[test]
    fn test_parse_config_without_name_and_with_uuid_and_labels() {
        let toml = r#"
uuid = "70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1"
max_cores = 1
memory = 64
elf = "app"

[labels]
app = "memcached"
tenant = "customer-a"
"#;
        let specs = parse_config(toml).expect("parse identity metadata");
        assert_eq!(specs[0].name, None);
        assert_eq!(
            specs[0].uuid,
            Some(Uuid::parse_str("70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1").unwrap())
        );
        assert_eq!(
            specs[0].labels.get("app").map(String::as_str),
            Some("memcached")
        );
    }

    #[test]
    fn test_parse_rejects_duplicate_vm_uuids() {
        let toml = r#"
[[vm]]
uuid = "70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1"
max_cores = 1
memory = 64
elf = "a"

[[vm]]
uuid = "70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1"
max_cores = 1
memory = 64
elf = "b"
"#;
        let err = parse_config(toml).expect_err("duplicate UUID rejected");
        assert!(err.contains("duplicate VM UUID"), "unexpected error: {err}");
    }

    #[test]
    fn test_merge_cli_overrides() {
        let mut spec = VmSpec {
            name: Some("original".to_string()),
            uuid: None,
            labels: BTreeMap::new(),
            max_cores: 2,
            memory: 128,
            elf: PathBuf::from("original"),
            env: Vec::new(),
            priority: "best-effort".to_string(),
            guaranteed_cores: 0,
            spinning_vcpus: 0,
            time_slice_us: None,
            allowed_cores: None,
            attached_dirs: Vec::new(),
            net: None,
        };
        let attached_dirs = vec![AttachedDirSpec {
            label: "config".to_string(),
            host_path: PathBuf::from("/tmp/cfg"),
        }];

        merge_cli_overrides(
            &mut spec,
            Some("override"),
            None,
            None,
            Some(4),
            None,
            Some(Path::new("override.elf")),
            Some(vec![("HYPERFLUX_NET_PROFILE".to_string(), "1".to_string())]),
            Some("latency-critical"),
            Some(1),
            Some(2),
            Some(500),
            Some("2,3".to_string()),
            Some(attached_dirs.clone()),
            None,
        );

        assert_eq!(spec.name.as_deref(), Some("override"));
        assert_eq!(spec.max_cores, 4);
        assert_eq!(spec.memory, 128); // unchanged
        assert_eq!(spec.elf, PathBuf::from("override.elf"));
        assert_eq!(
            spec.env,
            vec![("HYPERFLUX_NET_PROFILE".to_string(), "1".to_string())]
        );
        assert_eq!(spec.priority, "latency-critical"); // merge_cli_overrides passes through raw value
        assert_eq!(spec.guaranteed_cores, 1);
        assert_eq!(spec.spinning_vcpus, 2);
        assert_eq!(spec.time_slice_us, Some(500));
        assert_eq!(spec.allowed_cores.as_deref(), Some("2,3"));
        assert_eq!(spec.attached_dirs, attached_dirs);
        assert!(spec.net.is_none());
    }

    #[test]
    fn test_parse_packet_net_config() {
        let toml = r#"
name = "app"
max_cores = 4
memory = 256
elf = "app"

[net]
mode = "packet"
ipv4 = "10.77.0.40"
netmask = "255.255.255.0"
gateway = "10.77.0.1"
mac = "02:00:00:00:77:28"
mtu = 9000
jumbo_frame = "allow"
"#;
        let specs = parse_config(toml).expect("parse net config");
        let net = specs[0].net.as_ref().expect("net");
        assert_eq!(net.mode, "packet");
        assert_eq!(net.ipv4.as_deref(), Some("10.77.0.40"));
        assert_eq!(net.mac.as_deref(), Some("02:00:00:00:77:28"));
        assert_eq!(net.mtu, 9000);
        assert_eq!(net.jumbo_frame, "enabled");
    }

    #[test]
    fn test_parse_rejects_unknown_net_mode() {
        let toml = r#"
name = "app"
max_cores = 1
memory = 64
elf = "app"

[net]
mode = "host-socket"
"#;
        let err = parse_config(toml).expect_err("unknown mode rejected");
        assert!(
            err.contains("expected 'packet' or 'disabled'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_parse_rejects_empty_multi_vm() {
        let toml = r#"
vm = []
"#;
        assert!(parse_config(toml).is_err());
    }

    #[test]
    fn test_parse_rejects_duplicate_vm_names() {
        let toml = r#"
[[vm]]
name = "app"
max_cores = 1
memory = 64
elf = "a"

[[vm]]
name = "app"
max_cores = 1
memory = 64
elf = "b"
"#;
        let err = parse_config(toml).expect_err("duplicate VM names rejected");
        assert!(err.contains("duplicate VM name"), "unexpected error: {err}");
    }

    #[test]
    fn test_load_config_resolves_paths_relative_to_config_file() {
        let root = unique_temp_dir("path-resolution");
        let config_dir = root.join("configs").join("hyperflux");
        std::fs::create_dir_all(&config_dir).expect("create config dir");
        let config_path = config_dir.join("vm.toml");
        std::fs::write(
            &config_path,
            r#"
name = "memcached"
max_cores = 4
memory = 256
elf = "../../hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
priority = "latency-critical"
guaranteed_cores = 1
attached_dirs = [{ label = "config", host_path = "../memcached/default" }]
"#,
        )
        .expect("write config");

        let specs = load_config(&config_path).expect("load config");
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].name.as_deref(), Some("memcached"));
        assert_eq!(
            specs[0].elf,
            config_dir.join(
                "../../hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
            )
        );
        assert_eq!(specs[0].attached_dirs.len(), 1);
        assert_eq!(specs[0].attached_dirs[0].label, "config");
        assert_eq!(
            specs[0].attached_dirs[0].host_path,
            config_dir.join("../memcached/default")
        );

        std::fs::remove_dir_all(root).expect("remove config temp dir");
    }

    #[test]
    fn test_checked_in_memcached_local_switch_config_parses() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../configs/hyperflux/memcached-local-switch.toml");
        let specs = load_config(&path).expect("load local-switch memcached config");
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0].priority, "latency_critical");
        assert_eq!(specs[0].allowed_cores.as_deref(), Some("16-23"));
        assert_eq!(
            specs[0].net.as_ref().and_then(|net| net.ipv4.as_deref()),
            Some("10.77.0.40")
        );
        assert_eq!(specs[1].priority, "latency_critical");
        assert_eq!(specs[1].max_cores, 4);
        assert_eq!(specs[1].guaranteed_cores, 4);
        assert_eq!(specs[1].spinning_vcpus, 4);
        assert_eq!(specs[1].allowed_cores.as_deref(), Some("24-27"));
        assert_eq!(
            specs[1].net.as_ref().and_then(|net| net.ipv4.as_deref()),
            Some("10.77.0.41")
        );
    }

    #[test]
    fn test_parse_rejects_removed_boot_core_fields() {
        let toml = r#"
name = "app"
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
name = "app"
max_cores = 1
memory = 64
elf = "app"
autostart = true
"#;
        let err = parse_config(toml).expect_err("autostart must be rejected");
        assert!(err.contains("autostart"), "unexpected error: {err}");
    }

    fn unique_temp_dir(name: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time before unix epoch")
            .as_nanos();
        std::env::temp_dir().join(format!("hf-ctl-{name}-{}-{nanos}", std::process::id()))
    }
}
