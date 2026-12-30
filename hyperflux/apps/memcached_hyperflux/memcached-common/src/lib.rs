#![cfg_attr(not(test), no_std)]

extern crate alloc;

pub mod loadgen;
pub mod protocol;
pub mod workload;

pub const DEFAULT_PORT: u16 = 11211;
pub const DEFAULT_CACHE_MB: usize = 64;
pub const DEFAULT_HASHPOWER: usize = 16;
pub const DEFAULT_ITEM_LOCK_POWER: usize = 12;
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;
pub const DEFAULT_VALUE_BYTES: usize = 256;
pub const DEFAULT_KEYSPACE: u64 = 100_000;
pub const DEFAULT_SEED: u64 = 1;
pub const DEFAULT_ZIPF_THETA: f64 = 0.99;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    pub cache_mb: usize,
    pub hashpower: usize,
    pub item_lock_power: usize,
    pub shards: usize,
    pub buckets_per_shard: usize,
    pub max_connections: usize,
    pub value_bytes: usize,
    /// Whether replies carry the times at which the server handled the request.
    pub timing: bool,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            cache_mb: DEFAULT_CACHE_MB,
            hashpower: DEFAULT_HASHPOWER,
            item_lock_power: DEFAULT_ITEM_LOCK_POWER,
            shards: 8,
            buckets_per_shard: 4096,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            value_bytes: DEFAULT_VALUE_BYTES,
            timing: true,
        }
    }
}

pub fn parse_run_cfg(bytes: &[u8]) -> Result<RunConfig, &'static str> {
    let s = core::str::from_utf8(bytes).map_err(|_| "run.cfg is not utf-8")?;
    let mut cfg = RunConfig::default();
    let mut item_lock_power_explicit = false;

    for raw_line in s.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err("run.cfg line must be key=value");
        };
        let key = key.trim();
        let value = value.trim();
        match key {
            "cache_mb" => cfg.cache_mb = parse_usize(value)?,
            "hashpower" => cfg.hashpower = parse_usize(value)?,
            "item_lock_power" => {
                cfg.item_lock_power = parse_usize(value)?;
                item_lock_power_explicit = true;
            }
            "shards" => cfg.shards = parse_usize(value)?,
            "buckets_per_shard" => {
                cfg.buckets_per_shard = parse_usize(value)?;
                cfg.hashpower = log2_ceil(cfg.buckets_per_shard.max(1));
            }
            "max_connections" => cfg.max_connections = parse_usize(value)?,
            "value_bytes" => cfg.value_bytes = parse_usize(value)?,
            "timing" => {
                cfg.timing = match value {
                    "0" => false,
                    "1" => true,
                    _ => return Err("timing must be 0 or 1"),
                }
            }
            _ => return Err("unknown run.cfg key"),
        }
    }

    if cfg.cache_mb == 0 {
        return Err("cache_mb must be > 0");
    }
    if cfg.shards == 0 {
        return Err("shards must be > 0");
    }
    if cfg.hashpower == 0 || cfg.hashpower >= usize::BITS as usize {
        return Err("hashpower must be between 1 and pointer width");
    }
    if !item_lock_power_explicit && cfg.item_lock_power >= cfg.hashpower {
        cfg.item_lock_power = cfg.hashpower.saturating_sub(1).max(1);
    }
    if cfg.item_lock_power == 0 || cfg.item_lock_power >= cfg.hashpower {
        return Err("item_lock_power must be > 0 and < hashpower");
    }
    if cfg.max_connections == 0 {
        return Err("max_connections must be > 0");
    }
    if cfg.value_bytes == 0 {
        return Err("value_bytes must be > 0");
    }
    Ok(cfg)
}

fn log2_ceil(value: usize) -> usize {
    if value <= 1 {
        return 1;
    }
    usize::BITS as usize - (value - 1).leading_zeros() as usize
}

fn parse_usize(s: &str) -> Result<usize, &'static str> {
    let mut out = 0usize;
    if s.is_empty() {
        return Err("empty integer value");
    }
    for b in s.bytes() {
        if !b.is_ascii_digit() {
            return Err("integer value contains non-digit");
        }
        out = out
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as usize))
            .ok_or("integer value overflow")?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_run_cfg() {
        let cfg =
            parse_run_cfg(b"cache_mb=32\nhashpower=12\nitem_lock_power=10\nmax_connections=16\n")
                .unwrap();
        assert_eq!(cfg.cache_mb, 32);
        assert_eq!(cfg.hashpower, 12);
        assert_eq!(cfg.item_lock_power, 10);
        assert_eq!(cfg.max_connections, 16);
        assert_eq!(cfg.value_bytes, DEFAULT_VALUE_BYTES);
        assert!(cfg.timing);
        assert!(!parse_run_cfg(b"timing=0\n").unwrap().timing);
        assert!(parse_run_cfg(b"timing=yes\n").is_err());
    }

    #[test]
    fn parses_legacy_bucket_alias() {
        let cfg =
            parse_run_cfg(b"cache_mb=32\nbuckets_per_shard=4096\nmax_connections=16\n").unwrap();
        assert_eq!(cfg.hashpower, 12);
    }

    #[test]
    fn rejects_lock_power_at_or_above_hashpower() {
        assert!(parse_run_cfg(b"hashpower=10\nitem_lock_power=10\n").is_err());
    }
}
