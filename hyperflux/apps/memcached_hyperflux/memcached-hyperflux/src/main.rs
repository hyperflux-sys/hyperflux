#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec;

use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println};
use memcached_common::{DEFAULT_PORT, RunConfig, parse_run_cfg};
use memcached_server::{Store, serve};

mod platform;
use platform::{Connection, FluxOs};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;

fn main() {
    let cfg = read_attached_run_cfg().unwrap_or_default();
    serial_println!(
        "memcached_hyperflux: starting port={} cache_mb={} hashpower={} item_lock_power={} max_connections={} timing={}",
        DEFAULT_PORT,
        cfg.cache_mb,
        cfg.hashpower,
        cfg.item_lock_power,
        cfg.max_connections,
        cfg.timing as u8
    );

    let store = Store::<FluxOs>::new(
        cfg.cache_mb.saturating_mul(1024 * 1024),
        cfg.hashpower,
        cfg.item_lock_power,
    );
    let listener = match TcpListener::bind(DEFAULT_PORT, LISTEN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("memcached_hyperflux: bind failed: {:?}", e);
            return;
        }
    };

    let error = listener.serve(cfg.max_connections, move |stream| {
        serve(&store, &mut Connection(stream), cfg.timing)
    });
    serial_println!("memcached_hyperflux: accept failed: {:?}", error);
}

fn read_attached_run_cfg() -> Option<RunConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match parse_run_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!("memcached_hyperflux: ignoring invalid run.cfg: {}", e);
            None
        }
    }
}
