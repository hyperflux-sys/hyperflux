//! hf-ctl: CLI tool for managing VMs through the Fluxion daemon.
//!
//! Communicates with the Fluxion daemon over a Unix socket using
//! newline-delimited JSON protocol.
//!
//! Resolves relative ELF paths to absolute paths client-side before
//! sending to the daemon.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use serde_json::json;
use uuid::Uuid;

mod config;

/// Default socket path matching Fluxion's default.
const DEFAULT_SOCKET: &str = "/var/run/fluxion.sock";

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum PriorityArg {
    #[value(alias = "lc", alias = "latency_critical")]
    LatencyCritical,
    #[default]
    #[value(alias = "be", alias = "best_effort")]
    BestEffort,
}

impl std::fmt::Display for PriorityArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = match self {
            Self::LatencyCritical => "latency_critical",
            Self::BestEffort => "best_effort",
        };
        f.write_str(value)
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum NetModeArg {
    Disabled,
    Packet,
}

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum NetJumboFrameArg {
    #[default]
    Auto,
    Enabled,
    Disabled,
}

#[derive(Clone, Debug, Default)]
struct RunNetOverrides {
    mode: Option<NetModeArg>,
    ipv4: Option<String>,
    netmask: Option<String>,
    gateway: Option<String>,
    mac: Option<String>,
    mtu: Option<u16>,
    jumbo_frame: Option<NetJumboFrameArg>,
}

impl RunNetOverrides {
    fn has_packet_identity(&self) -> bool {
        self.ipv4.is_some()
            || self.netmask.is_some()
            || self.gateway.is_some()
            || self.mac.is_some()
    }

    fn can_create_net_spec(&self) -> bool {
        self.mode.is_some() || self.has_packet_identity()
    }
}

fn net_jumbo_frame_arg(value: &str) -> NetJumboFrameArg {
    match value {
        "enabled" => NetJumboFrameArg::Enabled,
        "disabled" => NetJumboFrameArg::Disabled,
        _ => NetJumboFrameArg::Auto,
    }
}

fn parse_ipv4(value: &str) -> Option<u32> {
    let mut parts = value.split('.');
    let mut out = 0u32;
    for _ in 0..4 {
        let octet = parts.next()?.parse::<u8>().ok()? as u32;
        out = (out << 8) | octet;
    }
    parts.next().is_none().then_some(out)
}

fn parse_mac(value: &str) -> Option<[u8; 6]> {
    let mut mac = [0u8; 6];
    let mut parts = value.split(':');
    for byte in &mut mac {
        *byte = u8::from_str_radix(parts.next()?, 16).ok()?;
    }
    parts.next().is_none().then_some(mac)
}

fn require_ipv4(label: &str, value: Option<&str>) -> u32 {
    let Some(value) = value else {
        eprintln!("Error: --{label} is required when --net-mode packet is used");
        process::exit(2);
    };
    parse_ipv4(value).unwrap_or_else(|| {
        eprintln!("Error: --{label} must be a dotted IPv4 address");
        process::exit(2);
    })
}

fn require_mac(label: &str, value: Option<&str>) -> [u8; 6] {
    let Some(value) = value else {
        eprintln!("Error: --{label} is required when --net-mode packet is used");
        process::exit(2);
    };
    parse_mac(value).unwrap_or_else(|| {
        eprintln!("Error: --{label} must be a six-byte colon-separated MAC address");
        process::exit(2);
    })
}

fn optional_ipv4(label: &str, value: Option<&str>) -> u32 {
    value
        .map(|value| {
            parse_ipv4(value).unwrap_or_else(|| {
                eprintln!("Error: --{label} must be a dotted IPv4 address");
                process::exit(2);
            })
        })
        .unwrap_or(0)
}

fn parse_env_pair(value: &str) -> (String, String) {
    let Some((key, value)) = value.split_once('=') else {
        eprintln!("Error: --env must use KEY=VALUE syntax");
        process::exit(2);
    };
    if key.is_empty() {
        eprintln!("Error: --env key must not be empty");
        process::exit(2);
    }
    (key.to_string(), value.to_string())
}

fn parse_label_arg(value: &str) -> Result<(String, String), String> {
    let Some((key, value)) = value.split_once('=') else {
        return Err("expected KEY=VALUE".to_string());
    };
    let mut labels = BTreeMap::new();
    labels.insert(key.to_string(), value.to_string());
    config::validate_vm_labels(&labels)?;
    Ok((key.to_string(), value.to_string()))
}

fn label_map(entries: &[(String, String)]) -> Result<BTreeMap<String, String>, String> {
    let mut labels = BTreeMap::new();
    for (key, value) in entries {
        if labels.insert(key.clone(), value.clone()).is_some() {
            return Err(format!("duplicate VM label key '{key}'"));
        }
    }
    config::validate_vm_labels(&labels)?;
    Ok(labels)
}

fn label_map_or_exit(entries: &[(String, String)]) -> BTreeMap<String, String> {
    label_map(entries).unwrap_or_else(|message| {
        eprintln!("Error: {message}");
        process::exit(2);
    })
}

fn parse_attach_dir_arg(value: &str) -> Result<config::AttachedDirSpec, String> {
    let Some((label, host_path)) = value.split_once('=') else {
        return Err("expected LABEL=PATH".to_string());
    };
    if label.is_empty() {
        return Err("attached directory label must not be empty".to_string());
    }
    if host_path.is_empty() {
        return Err("attached directory host path must not be empty".to_string());
    }
    Ok(config::AttachedDirSpec {
        label: label.to_string(),
        host_path: PathBuf::from(host_path),
    })
}

fn build_net_json(
    mode: Option<NetModeArg>,
    ipv4: Option<&str>,
    netmask: Option<&str>,
    gateway: Option<&str>,
    mac: Option<&str>,
    mtu: u16,
    jumbo_frame: NetJumboFrameArg,
) -> serde_json::Value {
    let has_net_fields = ipv4.is_some() || netmask.is_some() || gateway.is_some() || mac.is_some();
    let mode = mode.unwrap_or(if has_net_fields {
        NetModeArg::Packet
    } else {
        NetModeArg::Disabled
    });
    match mode {
        NetModeArg::Disabled => serde_json::Value::Null,
        NetModeArg::Packet => json!({
            "mode": "packet",
            "ipv4": require_ipv4("net-ipv4", ipv4),
            "netmask": require_ipv4("net-netmask", netmask),
            "gateway": optional_ipv4("net-gateway", gateway),
            "mac": require_mac("net-mac", mac),
            "mtu": mtu,
            "jumbo_frame": jumbo_frame,
        }),
    }
}

fn run_net_overrides_from_cli(
    mode: Option<NetModeArg>,
    ipv4: Option<&str>,
    netmask: Option<&str>,
    gateway: Option<&str>,
    mac: Option<&str>,
    mtu: Option<u16>,
    jumbo_frame: Option<NetJumboFrameArg>,
) -> Option<RunNetOverrides> {
    let overrides = RunNetOverrides {
        mode,
        ipv4: ipv4.map(str::to_string),
        netmask: netmask.map(str::to_string),
        gateway: gateway.map(str::to_string),
        mac: mac.map(str::to_string),
        mtu,
        jumbo_frame,
    };
    (overrides.mode.is_some()
        || overrides.has_packet_identity()
        || overrides.mtu.is_some()
        || overrides.jumbo_frame.is_some())
    .then_some(overrides)
}

fn default_packet_net_spec() -> config::NetSpec {
    config::NetSpec {
        mode: "packet".to_string(),
        ipv4: None,
        netmask: None,
        gateway: None,
        mac: None,
        mtu: 1500,
        jumbo_frame: "auto".to_string(),
    }
}

fn net_spec_from_run_overrides(overrides: Option<&RunNetOverrides>) -> Option<config::NetSpec> {
    let overrides = overrides?;
    if !overrides.can_create_net_spec() {
        eprintln!(
            "Error: --net-mtu and --net-jumbo-frame require a [net] config block or --net-mode packet"
        );
        process::exit(2);
    }
    let mut net = default_packet_net_spec();
    apply_run_net_overrides_to_net(&mut net, overrides);
    Some(net)
}

fn apply_run_net_overrides(spec: &mut config::VmSpec, overrides: Option<&RunNetOverrides>) {
    let Some(overrides) = overrides else {
        return;
    };
    if spec.net.is_none() {
        if !overrides.can_create_net_spec() {
            eprintln!(
                "Error: --net-mtu and --net-jumbo-frame require a [net] config block or --net-mode packet"
            );
            process::exit(2);
        }
        spec.net = Some(default_packet_net_spec());
    }
    let net = spec.net.as_mut().expect("net spec inserted above");
    apply_run_net_overrides_to_net(net, overrides);
}

fn apply_run_net_overrides_to_net(net: &mut config::NetSpec, overrides: &RunNetOverrides) {
    if let Some(mode) = overrides.mode {
        net.mode = match mode {
            NetModeArg::Disabled => "disabled",
            NetModeArg::Packet => "packet",
        }
        .to_string();
    } else if overrides.has_packet_identity() {
        net.mode = "packet".to_string();
    }
    if let Some(ipv4) = &overrides.ipv4 {
        net.ipv4 = Some(ipv4.clone());
    }
    if let Some(netmask) = &overrides.netmask {
        net.netmask = Some(netmask.clone());
    }
    if let Some(gateway) = &overrides.gateway {
        net.gateway = Some(gateway.clone());
    }
    if let Some(mac) = &overrides.mac {
        net.mac = Some(mac.clone());
    }
    if let Some(mtu) = overrides.mtu {
        net.mtu = mtu;
    }
    if let Some(jumbo_frame) = overrides.jumbo_frame {
        net.jumbo_frame = match jumbo_frame {
            NetJumboFrameArg::Auto => "auto",
            NetJumboFrameArg::Enabled => "enabled",
            NetJumboFrameArg::Disabled => "disabled",
        }
        .to_string();
    }
}

fn build_config_net_json(net: Option<&config::NetSpec>) -> serde_json::Value {
    let Some(net) = net else {
        return serde_json::Value::Null;
    };
    match net.mode.as_str() {
        "disabled" => serde_json::Value::Null,
        "packet" => build_net_json(
            Some(NetModeArg::Packet),
            net.ipv4.as_deref(),
            net.netmask.as_deref(),
            net.gateway.as_deref(),
            net.mac.as_deref(),
            net.mtu,
            net_jumbo_frame_arg(&net.jumbo_frame),
        ),
        other => {
            eprintln!("Error: invalid net.mode '{other}'");
            process::exit(2);
        }
    }
}

/// hf-ctl: Manage VMs through the Fluxion daemon
#[derive(Parser)]
#[command(name = "hf-ctl", version, about)]
struct Cli {
    /// Path to the Fluxion daemon's Unix socket.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    socket: PathBuf,

    #[command(subcommand)]
    command: Command,
}

/// Explicit selector for commands that operate on exactly one VM.
#[derive(Args, Clone, Debug)]
#[group(required = true, multiple = false)]
struct VmSelectorArgs {
    /// Daemon-local runtime VM ID.
    #[arg(long)]
    id: Option<usize>,
    /// Persistent per-VM UUID.
    #[arg(long)]
    uuid: Option<Uuid>,
    /// Unique human-readable VM alias.
    #[arg(long)]
    name: Option<String>,
    /// Deprecated compatibility alias for `--name`.
    #[arg(long = "vm", hide = true)]
    legacy_name: Option<String>,
}

impl VmSelectorArgs {
    fn wire_json(&self) -> serde_json::Value {
        if let Some(id) = self.id {
            json!({ "id": id })
        } else if let Some(uuid) = self.uuid {
            json!({ "uuid": uuid })
        } else {
            let name = self
                .name
                .as_ref()
                .or(self.legacy_name.as_ref())
                .expect("clap requires one VM selector");
            json!({ "name": name })
        }
    }
}

impl PartialEq<&str> for VmSelectorArgs {
    fn eq(&self, other: &&str) -> bool {
        self.name.as_deref().or(self.legacy_name.as_deref()) == Some(*other)
    }
}

/// Optional selector used by metrics, where omission means all VMs.
#[derive(Args, Clone, Debug, Default)]
#[group(multiple = false)]
struct OptionalVmSelectorArgs {
    #[arg(long)]
    id: Option<usize>,
    #[arg(long)]
    uuid: Option<Uuid>,
    #[arg(long)]
    name: Option<String>,
    #[arg(long = "vm", hide = true)]
    legacy_name: Option<String>,
}

impl OptionalVmSelectorArgs {
    fn wire_json(&self) -> Option<serde_json::Value> {
        if self.id.is_none()
            && self.uuid.is_none()
            && self.name.is_none()
            && self.legacy_name.is_none()
        {
            None
        } else {
            Some(
                VmSelectorArgs {
                    id: self.id,
                    uuid: self.uuid,
                    name: self.name.clone(),
                    legacy_name: self.legacy_name.clone(),
                }
                .wire_json(),
            )
        }
    }
}

#[derive(Subcommand)]
enum Command {
    /// Create a new VM.
    Create {
        /// Optional unique human-readable VM alias.
        #[arg(long)]
        name: Option<String>,
        /// Persistent UUID to preserve during restore or migration.
        #[arg(long)]
        uuid: Option<Uuid>,
        /// Non-unique KEY=VALUE metadata. May be repeated.
        #[arg(long = "label", value_parser = parse_label_arg)]
        labels: Vec<(String, String)>,
        /// Total number of vCPUs (elastic ceiling).
        #[arg(long)]
        max_cores: usize,
        /// Memory in MB.
        #[arg(long)]
        memory: usize,
        /// Scheduling priority class for this VM.
        #[arg(long, default_value_t = PriorityArg::BestEffort)]
        priority: PriorityArg,
        /// Hard floor of cores preserved for this VM after boot.
        #[arg(long, default_value_t = 0)]
        guaranteed_cores: usize,
        /// Voluntary-yield spin floor for guest vCPU threads.
        #[arg(long, default_value_t = 0)]
        spinning_vcpus: usize,
        /// Linux-style physical core set this VM may use, e.g. "1-4,7,9".
        #[arg(long)]
        allowed_cores: Option<String>,
        /// Guest networking mode.
        #[arg(long, value_enum)]
        net_mode: Option<NetModeArg>,
        /// Static guest IPv4 address for packet mode, e.g. 10.10.0.2.
        #[arg(long)]
        net_ipv4: Option<String>,
        /// Static guest IPv4 netmask for packet mode, e.g. 255.255.255.0.
        #[arg(long)]
        net_netmask: Option<String>,
        /// Static guest default gateway for packet mode.
        #[arg(long)]
        net_gateway: Option<String>,
        /// Static guest MAC for packet mode, e.g. 02:00:00:00:00:02.
        #[arg(long)]
        net_mac: Option<String>,
        /// Guest IP MTU for packet mode.
        #[arg(long, default_value_t = 1500)]
        net_mtu: u16,
        /// Per-VM jumbo-frame policy for packet mode.
        #[arg(long, value_enum, default_value_t = NetJumboFrameArg::Auto)]
        net_jumbo_frame: NetJumboFrameArg,
    },
    /// Load an ELF binary and boot a VM.
    Boot {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// Path to the compiled guest ELF binary (relative or absolute).
        #[arg(long)]
        elf: PathBuf,
        /// Argument passed to the guest boot config. May be repeated.
        #[arg(long = "arg")]
        args: Vec<String>,
        /// Environment variable passed to the guest boot config as KEY=VALUE. May be repeated.
        #[arg(long = "env")]
        env: Vec<String>,
        /// Host directory exposed to the guest as LABEL. May be repeated.
        #[arg(long = "attach-dir", value_name = "LABEL=PATH", value_parser = parse_attach_dir_arg)]
        attached_dirs: Vec<config::AttachedDirSpec>,
    },
    /// Destroy a VM.
    Destroy {
        #[command(flatten)]
        vm: VmSelectorArgs,
    },
    /// List all managed VMs.
    List {
        /// Require exact KEY=VALUE label matches. May be repeated.
        #[arg(long = "label", value_parser = parse_label_arg)]
        labels: Vec<(String, String)>,
    },
    /// Show live orchestrator metrics.
    Metrics {
        #[command(flatten)]
        vm: OptionalVmSelectorArgs,
    },
    /// Show Fluxion daemon status.
    Info,
    /// Print Fluxion's calibrated host TSC frequency in Hz.
    TscFreq,
    /// Request safe parking of a vCPU.
    Park {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// vCPU ID to park.
        #[arg(long)]
        vcpu: usize,
    },
    /// Park a vCPU and wait until its core is reclaim-safe.
    Deschedule {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// vCPU ID to deschedule.
        #[arg(long)]
        vcpu: usize,
    },
    /// Force-activate a dormant vCPU on a specific core (wake a 0-core VM).
    Wake {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// vCPU ID to activate.
        #[arg(long)]
        vcpu: usize,
        /// Physical core to pin the vCPU to.
        #[arg(long)]
        core: usize,
    },
    /// Activate a vCPU on a core and wait until host activation completes.
    Schedule {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// vCPU ID to schedule.
        #[arg(long)]
        vcpu: usize,
        /// Physical core to pin the vCPU to.
        #[arg(long)]
        core: usize,
    },
    /// Set or clear a VM's allowed physical core set.
    SetCoreSet {
        #[command(flatten)]
        vm: VmSelectorArgs,
        /// Linux-style physical core set this VM may use, e.g. "1-4,7,9".
        #[arg(long, conflicts_with = "clear", required_unless_present = "clear")]
        cores: Option<String>,
        /// Clear the per-VM core-set constraint.
        #[arg(long, conflicts_with = "cores")]
        clear: bool,
    },
    /// Retrieve buffered serial console output for a VM.
    SerialOutput {
        #[command(flatten)]
        vm: VmSelectorArgs,
    },
    /// Get benchmark probe metrics from guest metrics region.
    BenchMetrics {
        #[command(flatten)]
        vm: VmSelectorArgs,
    },
    /// Create, load, and boot VM(s) in one step.
    Run {
        /// Path to a TOML config file (single-VM or multi-VM).
        #[arg(long, short = 'f')]
        config: Option<PathBuf>,
        /// Optional unique VM alias (overrides single-VM configs).
        #[arg(long)]
        name: Option<String>,
        /// Persistent UUID to preserve during restore or migration.
        #[arg(long)]
        uuid: Option<Uuid>,
        /// Non-unique KEY=VALUE metadata (overrides config labels when supplied).
        #[arg(long = "label", value_parser = parse_label_arg)]
        labels: Vec<(String, String)>,
        /// Total number of vCPUs (overrides config).
        #[arg(long)]
        max_cores: Option<usize>,
        /// Memory in MB (overrides config).
        #[arg(long)]
        memory: Option<usize>,
        /// Path to guest ELF binary (overrides config).
        #[arg(long)]
        elf: Option<PathBuf>,
        /// Environment variable passed to the guest boot config as KEY=VALUE. May be repeated.
        #[arg(long = "env")]
        env: Vec<String>,
        /// Priority class (overrides config).
        #[arg(long)]
        priority: Option<PriorityArg>,
        /// Guaranteed cores floor (overrides config).
        #[arg(long)]
        guaranteed_cores: Option<usize>,
        /// Voluntary-yield spin floor (overrides config).
        #[arg(long)]
        spinning_vcpus: Option<usize>,
        /// Linux-style physical core set this VM may use (overrides config).
        #[arg(long)]
        allowed_cores: Option<String>,
        /// Host directory exposed to the guest as LABEL. May be repeated.
        #[arg(long = "attach-dir", value_name = "LABEL=PATH", value_parser = parse_attach_dir_arg)]
        attached_dirs: Vec<config::AttachedDirSpec>,
        /// Guest networking mode override.
        #[arg(long, value_enum)]
        net_mode: Option<NetModeArg>,
        /// Static guest IPv4 address for packet mode, e.g. 10.77.0.40.
        #[arg(long)]
        net_ipv4: Option<String>,
        /// Static guest IPv4 netmask for packet mode, e.g. 255.255.255.0.
        #[arg(long)]
        net_netmask: Option<String>,
        /// Static guest default gateway for packet mode.
        #[arg(long)]
        net_gateway: Option<String>,
        /// Static guest MAC for packet mode, e.g. 02:00:00:00:77:28.
        #[arg(long)]
        net_mac: Option<String>,
        /// Guest IP MTU for packet mode.
        #[arg(long)]
        net_mtu: Option<u16>,
        /// Per-VM jumbo-frame policy override.
        #[arg(long, value_enum)]
        net_jumbo_frame: Option<NetJumboFrameArg>,
    },
}

fn main() {
    let cli = Cli::parse();

    let cmd_json = match &cli.command {
        Command::Create {
            name,
            uuid,
            labels,
            max_cores,
            memory,
            priority,
            guaranteed_cores,
            spinning_vcpus,
            allowed_cores,
            net_mode,
            net_ipv4,
            net_netmask,
            net_gateway,
            net_mac,
            net_mtu,
            net_jumbo_frame,
        } => {
            let net = build_net_json(
                *net_mode,
                net_ipv4.as_deref(),
                net_netmask.as_deref(),
                net_gateway.as_deref(),
                net_mac.as_deref(),
                *net_mtu,
                *net_jumbo_frame,
            );
            if let Some(name) = name {
                validate_vm_name_or_exit(name);
            }
            let labels = label_map_or_exit(labels);
            json!({
                "cmd": "create",
                "name": name,
                "uuid": uuid,
                "labels": labels,
                "max_cores": max_cores,
                "memory_mb": memory,
                "priority": priority,
                "guaranteed_cores": guaranteed_cores,
                "spinning_vcpus": spinning_vcpus,
                "allowed_cores": allowed_cores,
                "net": net,
            })
        }
        Command::Boot {
            vm,
            elf,
            args,
            env,
            attached_dirs,
        } => {
            // Resolve relative path to absolute path client-side
            let abs_path = canonicalize_elf_path(elf);
            let env: Vec<(String, String)> =
                env.iter().map(|value| parse_env_pair(value)).collect();
            let attached_dirs = canonicalize_attached_dirs(attached_dirs);
            json!({
                "cmd": "boot",
                "vm": vm.wire_json(),
                "elf_path": abs_path,
                "attached_dirs": attached_dirs,
                "args": args,
                "env": env,
            })
        }
        Command::Destroy { vm } => {
            json!({"cmd": "destroy", "vm": vm.wire_json()})
        }
        Command::List { labels } => {
            let labels = label_map_or_exit(labels);
            json!({"cmd": "list", "labels": labels})
        }
        Command::Metrics { vm } => {
            json!({"cmd": "metrics", "vm": vm.wire_json()})
        }
        Command::Info => json!({"cmd": "info"}),
        Command::TscFreq => json!({"cmd": "info"}),
        Command::Park { vm, vcpu } => {
            json!({"cmd": "park", "vm": vm.wire_json(), "vcpu_id": vcpu})
        }
        Command::Deschedule { vm, vcpu } => {
            json!({"cmd": "deschedule", "vm": vm.wire_json(), "vcpu_id": vcpu})
        }
        Command::Wake { vm, vcpu, core } => {
            json!({"cmd": "wake", "vm": vm.wire_json(), "vcpu_id": vcpu, "core_id": core})
        }
        Command::Schedule { vm, vcpu, core } => {
            json!({"cmd": "schedule", "vm": vm.wire_json(), "vcpu_id": vcpu, "core_id": core})
        }
        Command::SetCoreSet { vm, cores, clear } => {
            let allowed_cores = if *clear {
                serde_json::Value::Null
            } else {
                json!(cores.as_ref().expect("clap requires --cores or --clear"))
            };
            json!({"cmd": "set_core_set", "vm": vm.wire_json(), "allowed_cores": allowed_cores})
        }
        Command::SerialOutput { vm } => {
            json!({"cmd": "serial_output", "vm": vm.wire_json()})
        }
        Command::BenchMetrics { vm } => {
            json!({"cmd": "bench_metrics", "vm": vm.wire_json()})
        }
        Command::Run { .. } => {
            // Handled separately below
            serde_json::Value::Null
        }
    };

    // The `run` command has its own multi-step handling
    if let Command::Run {
        config,
        name,
        uuid,
        labels,
        max_cores,
        memory,
        elf,
        env,
        priority,
        guaranteed_cores,
        spinning_vcpus,
        allowed_cores,
        attached_dirs,
        net_mode,
        net_ipv4,
        net_netmask,
        net_gateway,
        net_mac,
        net_mtu,
        net_jumbo_frame,
    } = &cli.command
    {
        let attached_dirs = (!attached_dirs.is_empty()).then_some(attached_dirs.as_slice());
        let env = (!env.is_empty()).then(|| {
            env.iter()
                .map(|value| parse_env_pair(value))
                .collect::<Vec<_>>()
        });
        handle_run(
            &cli.socket,
            config.as_deref(),
            name.as_deref(),
            *uuid,
            (!labels.is_empty()).then(|| label_map_or_exit(labels)),
            *max_cores,
            *memory,
            elf.as_deref(),
            env,
            priority.as_ref(),
            *guaranteed_cores,
            *spinning_vcpus,
            allowed_cores.clone(),
            attached_dirs,
            run_net_overrides_from_cli(
                *net_mode,
                net_ipv4.as_deref(),
                net_netmask.as_deref(),
                net_gateway.as_deref(),
                net_mac.as_deref(),
                *net_mtu,
                *net_jumbo_frame,
            ),
        );
        return;
    }

    let response = send_command(&cli.socket, &cmd_json);

    // Pretty-print the response
    match serde_json::from_str::<serde_json::Value>(&response) {
        Ok(value) => {
            let success = value["success"].as_bool().unwrap_or(false);

            if let Command::TscFreq = &cli.command {
                if !success {
                    let msg = value["message"]
                        .as_str()
                        .unwrap_or("Fluxion info request failed");
                    eprintln!("✗ {msg}");
                    process::exit(1);
                }

                if let Some(freq_hz) = extract_host_tsc_freq_hz(&value) {
                    println!("{freq_hz}");
                    return;
                }

                eprintln!("Error: Fluxion info response missing positive host_tsc_freq_hz");
                process::exit(1);
            }

            if let Some(msg) = value["message"].as_str() {
                if success {
                    eprintln!("✓ {msg}");
                } else {
                    eprintln!("✗ {msg}");
                }
            }

            if let Some(data) = value.get("data") {
                print_response_warnings(data);

                // Pretty-print data
                println!(
                    "{}",
                    serde_json::to_string_pretty(data).unwrap_or_else(|_| data.to_string())
                );
            }

            if !success {
                process::exit(1);
            }
        }
        Err(_) => {
            // Raw output fallback
            println!("{response}");
        }
    }
}

fn validate_vm_name_or_exit(name: &str) {
    if let Err(message) = config::validate_vm_name(name) {
        eprintln!("Error: {message}");
        process::exit(2);
    }
}

fn print_response_warnings(data: &serde_json::Value) {
    let Some(warnings) = data.get("warnings").and_then(serde_json::Value::as_array) else {
        return;
    };
    for warning in warnings {
        if let Some(text) = warning.as_str() {
            eprintln!("warning: {text}");
        }
    }
}

fn extract_host_tsc_freq_hz(value: &serde_json::Value) -> Option<u64> {
    value
        .pointer("/data/host_tsc_freq_hz")
        .and_then(serde_json::Value::as_u64)
        .filter(|freq| *freq > 0)
}

/// Resolve an ELF path to an absolute path.
///
/// Uses std::fs::canonicalize to resolve relative paths, symlinks, etc.
/// Exits with an error if the file doesn't exist.
fn canonicalize_elf_path(path: &Path) -> String {
    match std::fs::canonicalize(path) {
        Ok(abs_path) => abs_path.to_string_lossy().into_owned(),
        Err(e) => {
            eprintln!("Error: cannot resolve ELF path '{}': {e}", path.display());
            eprintln!("Make sure the file exists and the path is correct.");
            process::exit(1);
        }
    }
}

fn canonicalize_attached_dirs(specs: &[config::AttachedDirSpec]) -> Vec<config::AttachedDirSpec> {
    specs
        .iter()
        .map(|spec| config::AttachedDirSpec {
            label: spec.label.clone(),
            host_path: canonicalize_attached_dir_path(&spec.host_path),
        })
        .collect()
}

fn canonicalize_attached_dir_path(path: &Path) -> PathBuf {
    let abs_path = match std::fs::canonicalize(path) {
        Ok(abs_path) => abs_path,
        Err(e) => {
            eprintln!(
                "Error: cannot resolve attached directory '{}': {e}",
                path.display()
            );
            eprintln!("Make sure the directory exists and the path is correct.");
            process::exit(1);
        }
    };
    if !abs_path.is_dir() {
        eprintln!(
            "Error: attached directory '{}' is not a directory",
            abs_path.display()
        );
        process::exit(1);
    }
    abs_path
}

/// Connect to the Fluxion daemon and send a JSON command.
///
/// Returns the response as a string.
/// Connection timeout for the Fluxion daemon.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);

fn send_command(socket_path: &Path, cmd: &serde_json::Value) -> String {
    let mut stream = match UnixStream::connect(socket_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "Error: cannot connect to Fluxion daemon at '{}': {e}",
                socket_path.display()
            );
            if e.kind() == std::io::ErrorKind::PermissionDenied {
                eprintln!(
                    "Only root, the user who started Fluxion, and the group given to it with \
                     --socket-group may connect."
                );
            } else {
                eprintln!(
                    "Is Fluxion running? Start it with 'fluxion --socket {}', or use \
                     'hf-ctl --socket PATH' if it runs with another socket.",
                    socket_path.display()
                );
            }
            process::exit(1);
        }
    };

    // Set timeouts so hf-ctl doesn't hang if the daemon is unresponsive
    let _ = stream.set_read_timeout(Some(SOCKET_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SOCKET_TIMEOUT));

    let cmd_str = serde_json::to_string(cmd).expect("Failed to serialize command");

    if let Err(e) = writeln!(stream, "{cmd_str}") {
        eprintln!("Error: failed to send command: {e}");
        process::exit(1);
    }

    if let Err(e) = stream.flush() {
        eprintln!("Error: failed to flush: {e}");
        process::exit(1);
    }

    // Shut down write side to signal end of request
    let _ = stream.shutdown(std::net::Shutdown::Write);

    // Read response
    let reader = BufReader::new(&stream);
    let mut response = String::new();
    if let Some(line) = reader.lines().next() {
        match line {
            Ok(line) => {
                response = line;
            }
            Err(e) => {
                eprintln!("Error: failed to read response: {e}");
                process::exit(1);
            }
        }
    }

    if response.is_empty() {
        eprintln!("Error: empty response from daemon");
        process::exit(1);
    }

    response
}

/// Handle the unified `run` command: create → boot for each VM spec.
///
/// Supports three modes:
/// 1. Config file only (`--config`)
/// 2. Config file + CLI overrides (single-VM config only)
/// 3. CLI flags only (requires --max-cores, --memory, --elf)
#[allow(clippy::too_many_arguments)]
fn handle_run(
    socket_path: &Path,
    config_path: Option<&Path>,
    name: Option<&str>,
    uuid: Option<Uuid>,
    labels: Option<BTreeMap<String, String>>,
    max_cores: Option<usize>,
    memory: Option<usize>,
    elf: Option<&Path>,
    env: Option<Vec<(String, String)>>,
    priority: Option<&PriorityArg>,
    guaranteed_cores: Option<usize>,
    spinning_vcpus: Option<usize>,
    allowed_cores: Option<String>,
    attached_dirs: Option<&[config::AttachedDirSpec]>,
    net_overrides: Option<RunNetOverrides>,
) {
    let has_cli_overrides = name.is_some()
        || uuid.is_some()
        || labels.is_some()
        || max_cores.is_some()
        || memory.is_some()
        || elf.is_some()
        || env.is_some()
        || priority.is_some()
        || guaranteed_cores.is_some()
        || spinning_vcpus.is_some()
        || allowed_cores.is_some()
        || attached_dirs.is_some()
        || net_overrides.is_some();

    let specs = if let Some(path) = config_path {
        let mut specs = match config::load_config(path) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Error: {e}");
                process::exit(1);
            }
        };

        // Multi-VM configs do not support CLI overrides
        if specs.len() > 1 && has_cli_overrides {
            eprintln!("Error: CLI overrides are not supported with multi-VM config files.");
            eprintln!("Specify all VM parameters in the TOML file.");
            process::exit(1);
        }

        // Single-VM: merge CLI overrides
        if specs.len() == 1 {
            config::merge_cli_overrides(
                &mut specs[0],
                name,
                uuid,
                labels.clone(),
                max_cores,
                memory,
                elf,
                env.clone(),
                priority.map(|p| p.to_string()).as_deref(),
                guaranteed_cores,
                spinning_vcpus,
                allowed_cores.clone(),
                attached_dirs.map(|dirs| dirs.to_vec()),
                None,
            );
            apply_run_net_overrides(&mut specs[0], net_overrides.as_ref());
            if let Some(name) = specs[0].name.as_deref() {
                validate_vm_name_or_exit(name);
            }
            config::validate_vm_labels(&specs[0].labels).unwrap_or_else(|message| {
                eprintln!("Error: {message}");
                process::exit(1);
            });
        }

        specs
    } else {
        // No config file — require mandatory CLI args
        let name = name.map(str::to_string);
        if let Some(name) = name.as_deref() {
            validate_vm_name_or_exit(name);
        }
        let mc = match max_cores {
            Some(v) => v,
            None => {
                eprintln!("Error: --max-cores is required when not using --config");
                process::exit(1);
            }
        };
        let mem = match memory {
            Some(v) => v,
            None => {
                eprintln!("Error: --memory is required when not using --config");
                process::exit(1);
            }
        };
        let elf_path = match elf {
            Some(p) => p.to_path_buf(),
            None => {
                eprintln!("Error: --elf is required when not using --config");
                process::exit(1);
            }
        };
        let pri = priority
            .map(|p| p.to_string())
            .unwrap_or_else(|| "best_effort".to_string());

        vec![config::VmSpec {
            name,
            uuid,
            labels: labels.unwrap_or_default(),
            max_cores: mc,
            memory: mem,
            elf: elf_path,
            env: env.unwrap_or_default(),
            priority: pri,
            guaranteed_cores: guaranteed_cores.unwrap_or(0),
            spinning_vcpus: spinning_vcpus.unwrap_or(0),
            allowed_cores,
            attached_dirs: attached_dirs.map(|dirs| dirs.to_vec()).unwrap_or_default(),
            net: net_spec_from_run_overrides(net_overrides.as_ref()),
        }]
    };

    let mut succeeded = Vec::new();

    for spec in &specs {
        let elf_abs = canonicalize_elf_path(&spec.elf);
        let requested_name = spec.name.as_deref().unwrap_or("<auto>");

        // Step 1: Create
        let create_json = json!({
            "cmd": "create",
            "name": spec.name.as_deref(),
            "uuid": spec.uuid,
            "labels": spec.labels,
            "max_cores": spec.max_cores,
            "memory_mb": spec.memory,
            "priority": spec.priority,
            "guaranteed_cores": spec.guaranteed_cores,
            "spinning_vcpus": spec.spinning_vcpus,
            "allowed_cores": spec.allowed_cores.as_ref(),
            "net": build_config_net_json(spec.net.as_ref()),
        });

        let response = send_command(socket_path, &create_json);
        let parsed: serde_json::Value = match serde_json::from_str(&response) {
            Ok(v) => v,
            Err(_) => {
                eprintln!(
                    "Error: invalid response from daemon for VM '{}': {response}",
                    requested_name
                );
                report_partial_success(&succeeded);
                process::exit(1);
            }
        };

        if !parsed["success"].as_bool().unwrap_or(false) {
            let msg = parsed["message"].as_str().unwrap_or("unknown error");
            eprintln!("✗ VM '{requested_name}' create failed: {msg}");
            report_partial_success(&succeeded);
            process::exit(1);
        }
        let data = parsed.get("data").unwrap_or_else(|| {
            eprintln!("Error: create response for VM '{requested_name}' has no data");
            process::exit(1);
        });
        print_response_warnings(data);
        let vm_id = data
            .get("vm_id")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_else(|| {
                eprintln!("Error: create response for VM '{requested_name}' has no vm_id");
                process::exit(1);
            }) as usize;
        let vm_uuid = data
            .get("uuid")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("<missing>");
        let actual_name = data
            .get("name")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(requested_name)
            .to_string();

        eprintln!(
            "✓ VM '{}' created (id={}, uuid={}, max_cores={}, memory={}MB)",
            actual_name, vm_id, vm_uuid, spec.max_cores, spec.memory
        );

        // Step 2: Boot
        let boot_json = json!({
            "cmd": "boot",
            "vm": { "id": vm_id },
            "elf_path": elf_abs,
            "attached_dirs": canonicalize_attached_dirs(&spec.attached_dirs),
            "env": spec.env,
        });

        let response = send_command(socket_path, &boot_json);
        let parsed: serde_json::Value = match serde_json::from_str(&response) {
            Ok(v) => v,
            Err(_) => {
                eprintln!(
                    "Error: invalid boot response for VM '{}': {response}",
                    actual_name
                );
                report_partial_success(&succeeded);
                process::exit(1);
            }
        };

        if !parsed["success"].as_bool().unwrap_or(false) {
            let msg = parsed["message"].as_str().unwrap_or("unknown error");
            eprintln!("✗ VM '{}' (id={vm_id}) boot failed: {msg}", actual_name);
            report_partial_success(&succeeded);
            process::exit(1);
        }

        eprintln!(
            "✓ VM '{}' (id={vm_id}) booted (elf={})",
            actual_name,
            spec.elf.display()
        );
        succeeded.push(format!("{actual_name} (id={vm_id}, uuid={vm_uuid})"));
    }

    eprintln!("✓ All {} VM(s) running", succeeded.len());
}

fn report_partial_success(succeeded: &[String]) {
    if !succeeded.is_empty() {
        eprintln!(
            "Note: {} VM(s) were successfully created and booted before this error: {}",
            succeeded.len(),
            succeeded.join(", ")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_command_json() {
        let cmd = json!({
            "cmd": "create",
            "name": "app",
            "max_cores": 4,
            "memory_mb": 64,
            "priority": PriorityArg::BestEffort
        });
        assert_eq!(cmd["cmd"], "create");
        assert_eq!(cmd["name"], "app");
        assert_eq!(cmd["max_cores"], 4);
        assert_eq!(cmd["memory_mb"], 64);
        assert_eq!(cmd["priority"], "best_effort");
    }

    #[test]
    fn test_create_command_supports_explicit_latency_critical_priority() {
        let cmd = json!({
            "cmd": "create",
            "name": "app",
            "max_cores": 4,
            "memory_mb": 64,
            "priority": PriorityArg::LatencyCritical
        });
        assert_eq!(cmd["priority"], "latency_critical");
    }

    #[test]
    fn test_cli_accepts_wire_priority_spelling() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--name",
            "app",
            "--max-cores",
            "4",
            "--memory",
            "64",
            "--priority",
            "latency_critical",
        ])
        .expect("parse create command");

        match cli.command {
            Command::Create { priority, .. } => {
                assert!(matches!(priority, PriorityArg::LatencyCritical));
            }
            _ => panic!("expected create command"),
        }
    }

    #[test]
    fn test_cli_parses_create_scheduling_flags() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--name",
            "app",
            "--max-cores",
            "4",
            "--memory",
            "64",
            "--guaranteed-cores",
            "1",
            "--spinning-vcpus",
            "2",
            "--allowed-cores",
            "1-4,7",
        ])
        .expect("parse create command with scheduling flags");

        match cli.command {
            Command::Create {
                max_cores,
                guaranteed_cores,
                spinning_vcpus,
                allowed_cores,
                ..
            } => {
                assert_eq!(max_cores, 4);
                assert_eq!(guaranteed_cores, 1);
                assert_eq!(spinning_vcpus, 2);
                assert_eq!(allowed_cores.as_deref(), Some("1-4,7"));
            }
            _ => panic!("expected create command"),
        }
    }

    #[test]
    fn test_cli_create_allows_generated_name_and_accepts_labels() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--max-cores",
            "2",
            "--memory",
            "64",
            "--label",
            "app=memcached",
        ])
        .expect("parse create without name");
        match cli.command {
            Command::Create { name, labels, .. } => {
                assert_eq!(name, None);
                assert_eq!(labels, vec![("app".to_string(), "memcached".to_string())]);
            }
            _ => panic!("expected create command"),
        }
    }

    #[test]
    fn test_cli_vm_selectors_are_explicit_and_mutually_exclusive() {
        let by_id =
            Cli::try_parse_from(["hf-ctl", "destroy", "--id", "7"]).expect("parse ID selector");
        match by_id.command {
            Command::Destroy { vm } => assert_eq!(vm.wire_json(), json!({"id": 7})),
            _ => panic!("expected destroy command"),
        }

        let by_uuid = Cli::try_parse_from([
            "hf-ctl",
            "destroy",
            "--uuid",
            "70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1",
        ])
        .expect("parse UUID selector");
        match by_uuid.command {
            Command::Destroy { vm } => assert_eq!(
                vm.wire_json(),
                json!({"uuid": "70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1"})
            ),
            _ => panic!("expected destroy command"),
        }

        let by_name = Cli::try_parse_from(["hf-ctl", "destroy", "--name", "cache-1"])
            .expect("parse name selector");
        match by_name.command {
            Command::Destroy { vm } => {
                assert_eq!(vm.wire_json(), json!({"name": "cache-1"}))
            }
            _ => panic!("expected destroy command"),
        }

        assert!(
            Cli::try_parse_from(["hf-ctl", "destroy", "--id", "7", "--name", "cache-1"]).is_err(),
            "multiple selector kinds must be rejected"
        );
    }

    #[test]
    fn test_cli_rejects_removed_boot_core_flags() {
        let err = match Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--name",
            "app",
            "--max-cores",
            "4",
            "--memory",
            "64",
            "--initial-cores",
            "1",
        ]) {
            Ok(_) => panic!("initial-cores flag should be removed"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("unexpected argument '--initial-cores'"),
            "unexpected error: {err}"
        );

        let err = match Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--name",
            "app",
            "--max-cores",
            "4",
            "--memory",
            "64",
            "--autostart",
        ]) {
            Ok(_) => panic!("autostart flag should be removed"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("unexpected argument '--autostart'"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_boot_command_json() {
        let attached_dirs = vec![config::AttachedDirSpec {
            label: "config".to_string(),
            host_path: PathBuf::from("/tmp/cfg"),
        }];
        let cmd = json!({
            "cmd": "boot",
            "vm": "app",
            "elf_path": "/abs/path/to/app",
            "attached_dirs": attached_dirs,
        });
        assert_eq!(cmd["cmd"], "boot");
        assert_eq!(cmd["vm"], "app");
        assert_eq!(cmd["elf_path"], "/abs/path/to/app");
        assert_eq!(cmd["attached_dirs"][0]["label"], "config");
        assert_eq!(cmd["attached_dirs"][0]["host_path"], "/tmp/cfg");
    }

    #[test]
    fn test_parse_attach_dir_arg() {
        let spec = parse_attach_dir_arg("config=/tmp/cfg").expect("parse attach dir");
        assert_eq!(spec.label, "config");
        assert_eq!(spec.host_path, PathBuf::from("/tmp/cfg"));

        assert!(parse_attach_dir_arg("missing-separator").is_err());
        assert!(parse_attach_dir_arg("=/tmp/cfg").is_err());
        assert!(parse_attach_dir_arg("config=").is_err());
    }

    #[test]
    fn test_cli_parses_boot_attach_dirs() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "boot",
            "--vm",
            "app",
            "--elf",
            "app.elf",
            "--attach-dir",
            "config=/tmp/cfg",
            "--attach-dir",
            "data=/tmp/data",
        ])
        .expect("parse boot command with attached dirs");

        match cli.command {
            Command::Boot {
                vm,
                elf,
                attached_dirs,
                ..
            } => {
                assert_eq!(vm, "app");
                assert_eq!(elf, PathBuf::from("app.elf"));
                assert_eq!(attached_dirs.len(), 2);
                assert_eq!(attached_dirs[0].label, "config");
                assert_eq!(attached_dirs[0].host_path, PathBuf::from("/tmp/cfg"));
                assert_eq!(attached_dirs[1].label, "data");
                assert_eq!(attached_dirs[1].host_path, PathBuf::from("/tmp/data"));
            }
            _ => panic!("expected boot command"),
        }
    }

    #[test]
    fn test_cli_parses_run_attach_dirs() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "run",
            "--name",
            "app",
            "--max-cores",
            "4",
            "--memory",
            "256",
            "--elf",
            "memcached_hyperflux",
            "--attach-dir",
            "config=configs/memcached/default",
            "--env",
            "HYPERFLUX_NET_PROFILE=1",
        ])
        .expect("parse run command with attached dir");

        match cli.command {
            Command::Run {
                attached_dirs, env, ..
            } => {
                assert_eq!(attached_dirs.len(), 1);
                assert_eq!(attached_dirs[0].label, "config");
                assert_eq!(
                    attached_dirs[0].host_path,
                    PathBuf::from("configs/memcached/default")
                );
                assert_eq!(env, vec!["HYPERFLUX_NET_PROFILE=1".to_string()]);
            }
            _ => panic!("expected run command"),
        }
    }

    #[test]
    fn test_run_cli_distinguishes_absent_and_explicit_net_policy_overrides() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "run",
            "--config",
            "vm.toml",
            "--net-jumbo-frame",
            "disabled",
        ])
        .expect("parse run command with jumbo override");

        match cli.command {
            Command::Run {
                net_mtu,
                net_jumbo_frame,
                ..
            } => {
                assert_eq!(net_mtu, None);
                assert!(matches!(net_jumbo_frame, Some(NetJumboFrameArg::Disabled)));
            }
            _ => panic!("expected run command"),
        }
    }

    #[test]
    fn test_run_net_policy_override_preserves_app_packet_identity() {
        let mut spec = config::VmSpec {
            name: Some("app".to_string()),
            uuid: None,
            labels: BTreeMap::new(),
            max_cores: 4,
            memory: 256,
            elf: PathBuf::from("app"),
            env: Vec::new(),
            priority: "best_effort".to_string(),
            guaranteed_cores: 0,
            spinning_vcpus: 0,
            allowed_cores: None,
            attached_dirs: Vec::new(),
            net: Some(config::NetSpec {
                mode: "packet".to_string(),
                ipv4: Some("10.77.0.40".to_string()),
                netmask: Some("255.255.255.0".to_string()),
                gateway: Some("10.77.0.1".to_string()),
                mac: Some("02:00:00:00:77:28".to_string()),
                mtu: 9000,
                jumbo_frame: "auto".to_string(),
            }),
        };
        let overrides = run_net_overrides_from_cli(
            None,
            None,
            None,
            None,
            None,
            None,
            Some(NetJumboFrameArg::Disabled),
        )
        .expect("jumbo policy override");

        apply_run_net_overrides(&mut spec, Some(&overrides));

        let net = spec.net.as_ref().expect("net");
        assert_eq!(net.mode, "packet");
        assert_eq!(net.ipv4.as_deref(), Some("10.77.0.40"));
        assert_eq!(net.netmask.as_deref(), Some("255.255.255.0"));
        assert_eq!(net.gateway.as_deref(), Some("10.77.0.1"));
        assert_eq!(net.mac.as_deref(), Some("02:00:00:00:77:28"));
        assert_eq!(net.mtu, 9000);
        assert_eq!(net.jumbo_frame, "disabled");

        let json = build_config_net_json(spec.net.as_ref());
        assert_eq!(json["ipv4"], parse_ipv4("10.77.0.40").unwrap());
        assert_eq!(json["mtu"], 9000);
        assert_eq!(json["jumbo_frame"], "disabled");
    }

    #[test]
    fn test_parse_env_pair() {
        assert_eq!(
            parse_env_pair("MODE=bench"),
            ("MODE".to_string(), "bench".to_string())
        );
        assert_eq!(
            parse_env_pair("EMPTY="),
            ("EMPTY".to_string(), "".to_string())
        );
    }

    #[test]
    fn test_list_command_json() {
        let cmd = json!({"cmd": "list"});
        assert_eq!(cmd["cmd"], "list");
    }

    #[test]
    fn test_info_command_json() {
        let cmd = json!({"cmd": "info"});
        assert_eq!(cmd["cmd"], "info");
    }

    #[test]
    fn test_tsc_freq_command_uses_info_api() {
        let cli = Cli::try_parse_from(["hf-ctl", "tsc-freq"]).expect("parse tsc-freq command");
        assert!(matches!(cli.command, Command::TscFreq));

        let cmd = json!({"cmd": "info"});
        assert_eq!(cmd["cmd"], "info");
    }

    #[test]
    fn test_extract_host_tsc_freq_hz_requires_positive_info_field() {
        let response = json!({
            "success": true,
            "message": "Fluxion status",
            "data": {
                "host_tsc_freq_hz": 3_200_000_000u64
            }
        });
        assert_eq!(extract_host_tsc_freq_hz(&response), Some(3_200_000_000));

        let zero = json!({
            "success": true,
            "data": {
                "host_tsc_freq_hz": 0
            }
        });
        assert_eq!(extract_host_tsc_freq_hz(&zero), None);

        let missing = json!({"success": true, "data": {}});
        assert_eq!(extract_host_tsc_freq_hz(&missing), None);
    }

    #[test]
    fn test_destroy_command_json() {
        let cmd = json!({"cmd": "destroy", "vm": "app"});
        assert_eq!(cmd["cmd"], "destroy");
        assert_eq!(cmd["vm"], "app");
    }

    #[test]
    fn test_metrics_command_with_vm() {
        let cmd = json!({"cmd": "metrics", "vm": "app"});
        assert_eq!(cmd["vm"], "app");
    }

    #[test]
    fn test_metrics_command_without_vm() {
        let cmd = json!({"cmd": "metrics", "vm": null});
        assert!(cmd["vm"].is_null());
    }

    #[test]
    fn test_park_command_json() {
        let cmd = json!({"cmd": "park", "vm": "app", "vcpu_id": 2});
        assert_eq!(cmd["vcpu_id"], 2);
    }

    #[test]
    fn test_deschedule_command_json() {
        let cmd = json!({"cmd": "deschedule", "vm": "app", "vcpu_id": 2});
        assert_eq!(cmd["cmd"], "deschedule");
        assert_eq!(cmd["vm"], "app");
        assert_eq!(cmd["vcpu_id"], 2);
    }

    #[test]
    fn test_wake_command_json() {
        let cmd = json!({"cmd": "wake", "vm": "app", "vcpu_id": 0, "core_id": 3});
        assert_eq!(cmd["cmd"], "wake");
        assert_eq!(cmd["vm"], "app");
        assert_eq!(cmd["vcpu_id"], 0);
        assert_eq!(cmd["core_id"], 3);
    }

    #[test]
    fn test_schedule_command_json() {
        let cmd = json!({"cmd": "schedule", "vm": "app", "vcpu_id": 0, "core_id": 3});
        assert_eq!(cmd["cmd"], "schedule");
        assert_eq!(cmd["vm"], "app");
        assert_eq!(cmd["vcpu_id"], 0);
        assert_eq!(cmd["core_id"], 3);
    }

    #[test]
    fn test_set_core_set_command_json() {
        let cmd = json!({"cmd": "set_core_set", "vm": "app", "allowed_cores": "1-4,7"});
        assert_eq!(cmd["cmd"], "set_core_set");
        assert_eq!(cmd["vm"], "app");
        assert_eq!(cmd["allowed_cores"], "1-4,7");

        let clear = json!({"cmd": "set_core_set", "vm": "app", "allowed_cores": null});
        assert!(clear["allowed_cores"].is_null());
    }

    #[test]
    fn test_cli_parses_set_core_set() {
        let cli = Cli::try_parse_from(["hf-ctl", "set-core-set", "--vm", "app", "--cores", "2,4"])
            .expect("parse set-core-set command");
        match cli.command {
            Command::SetCoreSet { vm, cores, clear } => {
                assert_eq!(vm, "app");
                assert_eq!(cores.as_deref(), Some("2,4"));
                assert!(!clear);
            }
            _ => panic!("expected SetCoreSet command"),
        }

        let cli = Cli::try_parse_from(["hf-ctl", "set-core-set", "--vm", "app", "--clear"])
            .expect("parse set-core-set clear command");
        match cli.command {
            Command::SetCoreSet { vm, cores, clear } => {
                assert_eq!(vm, "app");
                assert_eq!(cores, None);
                assert!(clear);
            }
            _ => panic!("expected SetCoreSet command"),
        }
    }

    #[test]
    fn test_bench_metrics_command_json() {
        let cmd = json!({"cmd": "bench_metrics", "vm": "app"});
        assert_eq!(cmd["cmd"], "bench_metrics");
        assert_eq!(cmd["vm"], "app");
    }

    #[test]
    fn test_cli_parses_bench_metrics() {
        let cli = Cli::try_parse_from(["hf-ctl", "bench-metrics", "--vm", "app"])
            .expect("parse bench-metrics command");
        match cli.command {
            Command::BenchMetrics { vm } => assert_eq!(vm, "app"),
            _ => panic!("expected BenchMetrics command"),
        }
    }

    #[test]
    fn test_cli_parses_deschedule_and_schedule() {
        let cli = Cli::try_parse_from(["hf-ctl", "deschedule", "--vm", "app", "--vcpu", "1"])
            .expect("parse deschedule command");
        match cli.command {
            Command::Deschedule { vm, vcpu } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu, 1);
            }
            _ => panic!("expected Deschedule command"),
        }

        let cli = Cli::try_parse_from([
            "hf-ctl", "schedule", "--vm", "app", "--vcpu", "1", "--core", "7",
        ])
        .expect("parse schedule command");
        match cli.command {
            Command::Schedule { vm, vcpu, core } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu, 1);
                assert_eq!(core, 7);
            }
            _ => panic!("expected Schedule command"),
        }
    }
}
