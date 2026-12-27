//! The answer to the `core_stats` command.
//!
//! Every number is a total since the daemon or the VM started. Subtract an
//! earlier answer to get what happened in between.

use serde::Deserialize;
use serde_json::{Value, json};

/// The newest version of the answer that these types understand.
pub const SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Deserialize)]
pub struct CoreStats {
    pub schema_version: u32,
    /// Changes when the daemon restarts, which also resets every total.
    pub daemon_uuid: String,
    /// How cores move between VMs: `kflux` or `affinity`.
    pub backend: String,
    pub control_core: usize,
    pub dataplane_core: usize,
    /// The cores that VMs may use.
    pub vm_cores: Vec<usize>,
    /// Host time of the answer. Only differences between answers have a meaning.
    pub time_ns: u64,
    pub vms: Vec<VmCoreStats>,
    /// From asking one VM for a core until Fluxion has given it to another VM.
    pub transfers: LatencyStats,
    /// From choosing a free core until Fluxion has given it to a VM.
    pub wakes: LatencyStats,
}

#[derive(Clone, Debug, Deserialize)]
pub struct VmCoreStats {
    pub id: u64,
    pub uuid: String,
    pub name: String,
    pub status: String,
    /// `latency_critical` or `best_effort`.
    pub priority: String,
    pub max_cores: usize,
    pub guaranteed_cores: usize,
    pub memory_mb: usize,
    /// The cores this VM has run on.
    pub cores: Vec<CoreEntry>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct CoreEntry {
    pub core: usize,
    /// How long the VM's vCPUs have had the core.
    pub busy_ns: u64,
    /// How often one of them got it.
    pub grants: u64,
    /// Whether one of them has it now.
    pub running: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct LatencyStats {
    pub count: u64,
    pub sum_ns: u64,
    /// The largest latency each bucket covers and its count, ascending.
    pub buckets: Vec<(u64, u64)>,
}

#[derive(Deserialize)]
struct Answer<T> {
    success: bool,
    #[serde(default)]
    message: String,
    data: Option<T>,
}

impl CoreStats {
    /// The command to send.
    pub fn command() -> Value {
        json!({"cmd": "core_stats"})
    }

    /// Read the daemon's answer to [`Self::command`].
    pub fn parse(answer: &str) -> Result<Self, String> {
        match serde_json::from_str::<Answer<Self>>(answer) {
            Ok(Answer {
                success: true,
                data: Some(stats),
                ..
            }) if stats.schema_version <= SCHEMA_VERSION => Ok(stats),
            _ => Err(Self::explain(answer)),
        }
    }

    /// Say why `answer` cannot be used.
    fn explain(answer: &str) -> String {
        let answer: Answer<Value> = match serde_json::from_str(answer) {
            Ok(answer) => answer,
            Err(error) => return format!("unexpected answer from Fluxion: {error}"),
        };
        if !answer.success {
            // An older daemon names the commands it knows.
            if answer.message.contains("unknown variant") {
                return "this Fluxion does not report core usage; build and start a newer one"
                    .to_owned();
            }
            return answer.message;
        }
        let data = answer.data.unwrap_or_default();
        let version = data["schema_version"].as_u64().unwrap_or(0);
        if version > u64::from(SCHEMA_VERSION) {
            return format!(
                "this Fluxion reports core usage in version {version}, and this tool reads up to \
                 version {SCHEMA_VERSION}; build a newer tool"
            );
        }
        match serde_json::from_value::<Self>(data) {
            Ok(_) => "unexpected answer from Fluxion".to_owned(),
            Err(error) => format!("unexpected answer from Fluxion: {error}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failures_are_explained() {
        let old = r#"{"success":false,"message":"Invalid JSON: unknown variant `core_stats`"}"#;
        assert!(CoreStats::parse(old).unwrap_err().contains("newer one"));
        let starting = r#"{"success":false,"message":"Fluxion is still starting"}"#;
        assert_eq!(
            CoreStats::parse(starting).unwrap_err(),
            "Fluxion is still starting"
        );
        let new = r#"{"success":true,"message":"","data":{"schema_version":2}}"#;
        assert!(CoreStats::parse(new).unwrap_err().contains("newer tool"));
        assert!(CoreStats::parse("no json").is_err());
    }
}
