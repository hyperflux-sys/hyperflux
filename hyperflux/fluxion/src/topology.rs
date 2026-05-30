//! CPU topology scanner for core auto-detection.
//!
//! Scans sysfs to find available cores and their hyperthreading siblings,
//! following Caladan's `sched_scan_node()` pattern. Used to auto-select
//! control and dataplane cores when not specified via CLI flags.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

/// Information about a single logical CPU.
#[derive(Debug, Clone)]
pub struct CpuInfo {
    /// Logical CPU ID (e.g., 0, 1, 2, ...)
    pub cpu_id: usize,
    /// Physical core ID (shared by HT siblings)
    pub core_id: usize,
    /// NUMA node
    pub numa_node: usize,
    /// HT sibling CPU IDs (empty if HT disabled)
    pub siblings: Vec<usize>,
}

/// Result of scanning the CPU topology.
#[derive(Debug, Clone)]
pub struct Topology {
    /// All online CPUs, indexed by CPU ID.
    pub cpus: BTreeMap<usize, CpuInfo>,
}

impl Topology {
    /// Scan the system CPU topology from sysfs.
    pub fn scan() -> std::io::Result<Self> {
        let mut cpus = BTreeMap::new();
        let sysfs_base = Path::new("/sys/devices/system/cpu");

        // Find all online CPUs
        let online = parse_cpu_list(
            &fs::read_to_string(sysfs_base.join("online")).unwrap_or_else(|_| String::from("0")),
        );

        for cpu_id in &online {
            let cpu_dir = sysfs_base.join(format!("cpu{cpu_id}"));
            if !cpu_dir.exists() {
                continue;
            }

            let core_id = read_sysfs_int(&cpu_dir.join("topology/core_id")).unwrap_or(*cpu_id);

            let numa_node = find_numa_node(&cpu_dir).unwrap_or(0);

            let siblings = parse_cpu_list(
                &fs::read_to_string(cpu_dir.join("topology/thread_siblings_list"))
                    .unwrap_or_default(),
            )
            .into_iter()
            .filter(|&s| s != *cpu_id)
            .collect();

            cpus.insert(
                *cpu_id,
                CpuInfo {
                    cpu_id: *cpu_id,
                    core_id,
                    numa_node,
                    siblings,
                },
            );
        }

        Ok(Topology { cpus })
    }

    /// Get the HT sibling of a CPU, if it has one.
    pub fn ht_sibling(&self, cpu_id: usize) -> Option<usize> {
        self.cpus
            .get(&cpu_id)
            .and_then(|info| info.siblings.first().copied())
    }

    /// Auto-select control and dataplane cores.
    ///
    /// Following Caladan's pattern: use the first available core for control,
    /// and its HT sibling for dataplane. If there's no HT sibling, use the
    /// next available core.
    ///
    /// `allowed_cores`: if provided, only pick from these cores.
    /// Returns `(control_core, dataplane_core)`.
    pub fn auto_select_cores(&self, allowed_cores: Option<&[usize]>) -> Option<(usize, usize)> {
        let available: Vec<usize> = if let Some(allowed) = allowed_cores {
            allowed
                .iter()
                .copied()
                .filter(|c| self.cpus.contains_key(c))
                .collect()
        } else {
            self.cpus.keys().copied().collect()
        };

        if available.is_empty() {
            return None;
        }

        let ctrl_core = available[0];

        // Try HT sibling first (Caladan pattern), then next available
        let dp_core = self
            .ht_sibling(ctrl_core)
            .filter(|s| available.contains(s))
            .or_else(|| available.get(1).copied())
            .unwrap_or(ctrl_core); // Single-core fallback: share the core

        Some((ctrl_core, dp_core))
    }

    /// Auto-select control, dataplane, and network-reactor cores.
    pub fn auto_select_cores_with_net(
        &self,
        allowed_cores: Option<&[usize]>,
    ) -> Option<(usize, usize, usize)> {
        let (ctrl_core, dp_core) = self.auto_select_cores(allowed_cores)?;
        let available: Vec<usize> = if let Some(allowed) = allowed_cores {
            allowed
                .iter()
                .copied()
                .filter(|c| self.cpus.contains_key(c))
                .collect()
        } else {
            self.cpus.keys().copied().collect()
        };

        let net_core = available
            .iter()
            .copied()
            .find(|&cpu| cpu != ctrl_core && cpu != dp_core)
            .or_else(|| available.get(1).copied())
            .unwrap_or(ctrl_core);

        Some((ctrl_core, dp_core, net_core))
    }

    /// Get cores available for VMs (all cores except control and dataplane).
    pub fn vm_cores(
        &self,
        ctrl_core: usize,
        dp_core: usize,
        allowed_cores: Option<&[usize]>,
    ) -> Vec<usize> {
        let available: Vec<usize> = if let Some(allowed) = allowed_cores {
            allowed
                .iter()
                .copied()
                .filter(|c| self.cpus.contains_key(c))
                .collect()
        } else {
            self.cpus.keys().copied().collect()
        };

        available
            .into_iter()
            .filter(|&c| c != ctrl_core && c != dp_core)
            .collect()
    }

    /// Get VM cores while excluding the network-reactor core as well.
    pub fn vm_cores_with_net(
        &self,
        ctrl_core: usize,
        dp_core: usize,
        net_core: usize,
        allowed_cores: Option<&[usize]>,
    ) -> Vec<usize> {
        let available = self.vm_cores(ctrl_core, dp_core, allowed_cores);
        available.into_iter().filter(|&c| c != net_core).collect()
    }
}

/// Error returned by the strict Linux-style CPU-list parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CpuListParseError {
    Empty,
    EmptyToken,
    InvalidToken(String),
    InvalidRange(String),
    DescendingRange { start: usize, end: usize },
    UnknownCore { core: usize },
}

impl std::fmt::Display for CpuListParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "CPU list is empty"),
            Self::EmptyToken => write!(f, "CPU list contains an empty token"),
            Self::InvalidToken(token) => write!(f, "invalid CPU token '{token}'"),
            Self::InvalidRange(token) => write!(f, "invalid CPU range '{token}'"),
            Self::DescendingRange { start, end } => {
                write!(f, "invalid descending CPU range {start}-{end}")
            }
            Self::UnknownCore { core } => write!(f, "CPU {core} is not available"),
        }
    }
}

impl std::error::Error for CpuListParseError {}

/// Parse a Linux-style CPU list string like "0-3,5,7-9" into sorted CPU IDs.
///
/// Ranges are inclusive. Unlike [`parse_cpu_list`], malformed input is rejected
/// instead of silently ignored.
pub fn parse_cpu_list_strict(s: &str) -> Result<Vec<usize>, CpuListParseError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(CpuListParseError::Empty);
    }

    let mut result = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return Err(CpuListParseError::EmptyToken);
        }
        if let Some((start, end)) = part.split_once('-') {
            if start.trim().is_empty() || end.trim().is_empty() {
                return Err(CpuListParseError::InvalidRange(part.to_string()));
            }
            let start = start
                .trim()
                .parse::<usize>()
                .map_err(|_| CpuListParseError::InvalidRange(part.to_string()))?;
            let end = end
                .trim()
                .parse::<usize>()
                .map_err(|_| CpuListParseError::InvalidRange(part.to_string()))?;
            if start > end {
                return Err(CpuListParseError::DescendingRange { start, end });
            }
            result.extend(start..=end);
        } else {
            let cpu = part
                .parse::<usize>()
                .map_err(|_| CpuListParseError::InvalidToken(part.to_string()))?;
            result.push(cpu);
        }
    }
    result.sort();
    result.dedup();
    if result.is_empty() {
        return Err(CpuListParseError::Empty);
    }
    Ok(result)
}

/// Parse a CPU list and reject any CPU outside `available_cores`.
pub fn parse_cpu_list_for_pool(
    s: &str,
    available_cores: &[usize],
) -> Result<Vec<usize>, CpuListParseError> {
    let parsed = parse_cpu_list_strict(s)?;
    let available: BTreeSet<usize> = available_cores.iter().copied().collect();
    for core in &parsed {
        if !available.contains(core) {
            return Err(CpuListParseError::UnknownCore { core: *core });
        }
    }
    Ok(parsed)
}

/// Parse a CPU list string like "0-3,5,7-9" into a sorted Vec of CPU IDs.
///
/// Legacy compatibility helper for callsites that intentionally treat invalid
/// input as an empty list. New user-facing paths should use
/// [`parse_cpu_list_strict`] or [`parse_cpu_list_for_pool`].
pub fn parse_cpu_list(s: &str) -> Vec<usize> {
    parse_cpu_list_strict(s).unwrap_or_default()
}

/// Read a single integer from a sysfs file.
fn read_sysfs_int(path: &Path) -> Option<usize> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Find the NUMA node for a CPU by scanning its node* symlinks.
fn find_numa_node(cpu_dir: &Path) -> Option<usize> {
    for entry in fs::read_dir(cpu_dir).ok()? {
        let entry = entry.ok()?;
        let name = entry.file_name();
        let name = name.to_str()?;
        if let Some(stripped) = name.strip_prefix("node") {
            return stripped.parse().ok();
        }
    }
    None
}

/// Set a Linux thread's CPU affinity to a non-empty set of logical CPUs.
///
/// `tid == 0` keeps the Linux `sched_setaffinity` convention of targeting the
/// calling thread. Positive TIDs target a specific thread in the current
/// process.
pub fn set_thread_affinity_to_cores(tid: libc::pid_t, cores: &[usize]) -> std::io::Result<()> {
    if tid < 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("negative TID {tid} is invalid"),
        ));
    }
    if cores.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "CPU affinity mask cannot be empty",
        ));
    }

    let cpu_setsize = libc::CPU_SETSIZE as usize;
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::CPU_ZERO(&mut cpuset);
    }
    for &core in cores {
        if core >= cpu_setsize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("CPU {core} exceeds CPU_SETSIZE {}", cpu_setsize),
            ));
        }
        unsafe {
            libc::CPU_SET(core, &mut cpuset);
        }
    }

    unsafe {
        let ret = libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &cpuset);
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

fn current_thread_affinity() -> std::io::Result<libc::cpu_set_t> {
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::CPU_ZERO(&mut cpuset);
        let ret = libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut cpuset);
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(cpuset)
}

fn set_current_thread_affinity_mask(cpuset: &libc::cpu_set_t) -> std::io::Result<()> {
    unsafe {
        let ret = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), cpuset);
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Temporarily set the calling thread's affinity and restore it on drop.
///
/// Linux inherits a parent's affinity mask across `clone`, so this is useful
/// when child threads should be born on a target core pool without permanently
/// moving the parent.
#[derive(Debug)]
pub struct ScopedThreadAffinity {
    original: libc::cpu_set_t,
    active: bool,
}

impl ScopedThreadAffinity {
    pub fn set_current_to_cores(cores: &[usize]) -> std::io::Result<Self> {
        let original = current_thread_affinity()?;
        set_thread_affinity_to_cores(0, cores)?;
        Ok(Self {
            original,
            active: true,
        })
    }

    pub fn restore(&mut self) -> std::io::Result<()> {
        if !self.active {
            return Ok(());
        }
        set_current_thread_affinity_mask(&self.original)?;
        self.active = false;
        Ok(())
    }
}

impl Drop for ScopedThreadAffinity {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

/// Pin the calling thread to a specific CPU core.
pub fn pin_thread_to_core(core_id: usize) -> std::io::Result<()> {
    set_thread_affinity_to_cores(0, &[core_id])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_cpu_list_single() {
        assert_eq!(parse_cpu_list("0"), vec![0]);
        assert_eq!(parse_cpu_list("5"), vec![5]);
    }

    #[test]
    fn test_set_thread_affinity_to_cores_rejects_empty_mask() {
        let err = set_thread_affinity_to_cores(0, &[]).expect_err("empty mask should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_set_thread_affinity_to_cores_rejects_negative_tid() {
        let err = set_thread_affinity_to_cores(-1, &[0]).expect_err("negative TID should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_set_thread_affinity_to_cores_rejects_oversized_cpu() {
        let err = set_thread_affinity_to_cores(0, &[libc::CPU_SETSIZE as usize])
            .expect_err("oversized CPU should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_scoped_thread_affinity_rejects_empty_mask() {
        let err = ScopedThreadAffinity::set_current_to_cores(&[])
            .expect_err("empty scoped mask should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn test_scoped_thread_affinity_restores_original_mask() {
        let original = current_thread_affinity().expect("read current affinity");
        let first_allowed_core = (0..libc::CPU_SETSIZE as usize)
            .find(|&core| unsafe { libc::CPU_ISSET(core, &original) })
            .expect("current thread must have at least one allowed CPU");

        {
            let _guard = ScopedThreadAffinity::set_current_to_cores(&[first_allowed_core])
                .expect("set scoped affinity to currently allowed CPU");
            let narrowed = current_thread_affinity().expect("read narrowed affinity");
            assert!(unsafe { libc::CPU_ISSET(first_allowed_core, &narrowed) });
        }

        let restored = current_thread_affinity().expect("read restored affinity");
        for core in 0..libc::CPU_SETSIZE as usize {
            assert_eq!(
                unsafe { libc::CPU_ISSET(core, &restored) },
                unsafe { libc::CPU_ISSET(core, &original) },
                "CPU {core} restore mismatch"
            );
        }
    }

    #[test]
    fn test_parse_cpu_list_range() {
        assert_eq!(parse_cpu_list("0-3"), vec![0, 1, 2, 3]);
        assert_eq!(parse_cpu_list("2-5"), vec![2, 3, 4, 5]);
    }

    #[test]
    fn test_parse_cpu_list_mixed() {
        assert_eq!(parse_cpu_list("0-2,5,7-9"), vec![0, 1, 2, 5, 7, 8, 9]);
    }

    #[test]
    fn test_parse_cpu_list_empty() {
        assert_eq!(parse_cpu_list(""), Vec::<usize>::new());
        assert_eq!(parse_cpu_list("  "), Vec::<usize>::new());
    }

    #[test]
    fn test_parse_cpu_list_with_whitespace() {
        assert_eq!(parse_cpu_list(" 0 - 3 , 5 "), vec![0, 1, 2, 3, 5]);
    }

    #[test]
    fn test_parse_cpu_list_dedup() {
        assert_eq!(parse_cpu_list("0-2,1-3"), vec![0, 1, 2, 3]);
    }

    #[test]
    fn test_parse_cpu_list_strict_rejects_invalid_input() {
        assert!(matches!(
            parse_cpu_list_strict(""),
            Err(CpuListParseError::Empty)
        ));
        assert!(matches!(
            parse_cpu_list_strict("1,,2"),
            Err(CpuListParseError::EmptyToken)
        ));
        assert!(matches!(
            parse_cpu_list_strict("4-1"),
            Err(CpuListParseError::DescendingRange { start: 4, end: 1 })
        ));
        assert!(matches!(
            parse_cpu_list_strict("abc"),
            Err(CpuListParseError::InvalidToken(_))
        ));
    }

    #[test]
    fn test_parse_cpu_list_for_pool_rejects_unknown_core() {
        assert_eq!(
            parse_cpu_list_for_pool("1-3", &[1, 2, 3, 4]).expect("valid pool list"),
            vec![1, 2, 3]
        );
        assert!(matches!(
            parse_cpu_list_for_pool("1-3", &[1, 2]),
            Err(CpuListParseError::UnknownCore { core: 3 })
        ));
    }

    #[test]
    fn test_topology_scan() {
        // This test runs on a real system — just verify it doesn't panic
        // and returns at least one CPU.
        let topo = Topology::scan().expect("Failed to scan topology");
        assert!(!topo.cpus.is_empty(), "Should find at least one CPU");

        // CPU 0 should always exist
        assert!(topo.cpus.contains_key(&0), "CPU 0 should exist");
    }

    #[test]
    fn test_auto_select_cores() {
        let topo = Topology::scan().expect("Failed to scan topology");

        // Auto-select should return something valid
        let (ctrl, dp) = topo
            .auto_select_cores(None)
            .expect("Should auto-select cores");

        assert!(
            topo.cpus.contains_key(&ctrl),
            "Control core should be valid"
        );
        assert!(
            topo.cpus.contains_key(&dp),
            "Dataplane core should be valid"
        );
    }

    #[test]
    fn test_auto_select_with_allowed_cores() {
        let topo = Topology::scan().expect("Failed to scan topology");

        // Only allow specific cores
        let all_cores: Vec<usize> = topo.cpus.keys().copied().collect();
        if all_cores.len() >= 2 {
            let allowed = &all_cores[..2];
            let (ctrl, dp) = topo
                .auto_select_cores(Some(allowed))
                .expect("Should auto-select from allowed cores");
            assert!(
                allowed.contains(&ctrl),
                "Control core should be in allowed set"
            );
            assert!(
                allowed.contains(&dp),
                "Dataplane core should be in allowed set"
            );
        }
    }

    #[test]
    fn test_vm_cores_excludes_system_cores() {
        let topo = Topology::scan().expect("Failed to scan topology");
        let (ctrl, dp) = topo.auto_select_cores(None).expect("auto-select");
        let vm_cores = topo.vm_cores(ctrl, dp, None);
        assert!(
            !vm_cores.contains(&ctrl),
            "VM cores should not contain control core"
        );
        assert!(
            !vm_cores.contains(&dp),
            "VM cores should not contain dataplane core"
        );
    }
}
