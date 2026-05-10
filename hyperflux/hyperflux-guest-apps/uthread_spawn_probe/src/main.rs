#![no_std]
#![no_main]

hyperflux_fluxos::entry!(main);

fn main() {
    uthread_spawn_probe_common::run_env_bench();
}
