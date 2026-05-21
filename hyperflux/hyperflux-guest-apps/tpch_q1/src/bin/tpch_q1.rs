#![no_std]
#![no_main]

extern crate alloc;

#[path = "../../../../../eval/tpch/src/fluxos/q1_server.rs"]
mod q1_server;

hyperflux_fluxos::entry!(main);

fn main() {
    q1_server::main();
}
