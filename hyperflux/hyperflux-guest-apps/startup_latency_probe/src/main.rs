#![no_std]
#![no_main]

hyperflux_fluxos::entry!(main);

fn main() {
    hyperflux_fluxos::fluxos::experimental::record_probe(hyperflux_common::metrics::PROBE_APP_BASE);
    hyperflux_fluxos::fluxos::experimental::MetricsWriter::init(0).seal();
    hyperflux_fluxos::serial_println!("probe complete");
}
