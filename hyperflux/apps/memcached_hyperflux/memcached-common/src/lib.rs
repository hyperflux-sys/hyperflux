#![cfg_attr(not(test), no_std)]

extern crate alloc;

pub mod protocol;
pub mod store;
pub mod workload;

pub const DEFAULT_PORT: u16 = 11211;
pub const DEFAULT_CACHE_MB: usize = 64;
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;
pub const DEFAULT_VALUE_BYTES: usize = 256;
pub const DEFAULT_KEYSPACE: u64 = 100_000;
pub const DEFAULT_SEED: u64 = 1;
pub const DEFAULT_ZIPF_THETA: f64 = 0.99;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    pub cache_mb: usize,
    pub shards: usize,
    pub buckets_per_shard: usize,
    pub max_connections: usize,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            cache_mb: DEFAULT_CACHE_MB,
            shards: 8,
            buckets_per_shard: 4096,
            max_connections: DEFAULT_MAX_CONNECTIONS,
        }
    }
}

pub fn parse_run_cfg(bytes: &[u8]) -> Result<RunConfig, &'static str> {
    let s = core::str::from_utf8(bytes).map_err(|_| "run.cfg is not utf-8")?;
    let mut cfg = RunConfig::default();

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
            "shards" => cfg.shards = parse_usize(value)?,
            "buckets_per_shard" => cfg.buckets_per_shard = parse_usize(value)?,
            "max_connections" => cfg.max_connections = parse_usize(value)?,
            _ => return Err("unknown run.cfg key"),
        }
    }

    if cfg.cache_mb == 0 {
        return Err("cache_mb must be > 0");
    }
    if cfg.shards == 0 {
        return Err("shards must be > 0");
    }
    if cfg.buckets_per_shard == 0 {
        return Err("buckets_per_shard must be > 0");
    }
    if cfg.max_connections == 0 {
        return Err("max_connections must be > 0");
    }
    Ok(cfg)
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
            parse_run_cfg(b"cache_mb=32\nshards=4\nbuckets_per_shard=128\nmax_connections=16\n")
                .unwrap();
        assert_eq!(cfg.cache_mb, 32);
        assert_eq!(cfg.shards, 4);
        assert_eq!(cfg.buckets_per_shard, 128);
        assert_eq!(cfg.max_connections, 16);
    }
}
