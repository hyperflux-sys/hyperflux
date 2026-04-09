#![no_std]
#![no_main]

hyperflux_fluxos::entry!(main);

fn main() {
    uthread_spawn_probe_common::run_bench(uthread_spawn_probe_common::ConfigKind::WarmFast);
}
