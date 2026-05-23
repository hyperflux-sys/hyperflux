use std::net::{IpAddr, SocketAddr};

use eval_memcached::noop_server::{NoopServerConfig, run_noop_server};

fn main() {
    if let Err(e) = real_main() {
        eprintln!("memcached-noop-server: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let mut cfg = NoopServerConfig::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            "--addr" => cfg.addr = parse_addr(&next_value(&mut args, "--addr")?)?,
            "--port" => {
                let port: u16 = parse_value(&mut args, "--port")?;
                cfg.addr.set_port(port);
            }
            "--max-connections" => {
                cfg.max_connections = parse_value(&mut args, "--max-connections")?
            }
            "--value-bytes" => cfg.value_bytes = parse_value(&mut args, "--value-bytes")?,
            "--seed" => cfg.seed = parse_value(&mut args, "--seed")?,
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }
    if cfg.max_connections == 0 {
        return Err("--max-connections must be > 0".to_string());
    }
    if cfg.value_bytes == 0 {
        return Err("--value-bytes must be > 0".to_string());
    }
    eprintln!(
        "memcached-noop-server: listening addr={} max_connections={} value_bytes={}",
        cfg.addr, cfg.max_connections, cfg.value_bytes
    );
    run_noop_server(cfg).map_err(|e| e.to_string())
}

fn print_help() {
    println!(
        "Usage: memcached-noop-server [OPTIONS]\n\
         \n\
         Options:\n\
           --addr HOST:PORT       TCP listen address [default: 0.0.0.0:11211]\n\
           --port PORT           Override listen port [default: 11211]\n\
           --max-connections N   Accepted connections before graceful exit [default: 4096]\n\
           --value-bytes N       GET hit value size [default: 256]\n\
           --seed N              Deterministic value seed [default: 1]"
    );
}

fn parse_addr(value: &str) -> Result<SocketAddr, String> {
    if let Ok(addr) = value.parse::<SocketAddr>() {
        return Ok(addr);
    }
    let port = NoopServerConfig::default().addr.port();
    let ip = value
        .parse::<IpAddr>()
        .map_err(|e| format!("invalid --addr value {value}: {e}"))?;
    Ok(SocketAddr::new(ip, port))
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_value<T>(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let value = next_value(args, flag)?;
    value
        .parse::<T>()
        .map_err(|e| format!("invalid {flag} value {value}: {e}"))
}
