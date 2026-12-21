#![no_std]
#![no_main]
extern crate alloc;
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use hyperflux_fluxos::{
    serial_println, spawn_closure,
    time::{Duration, Instant},
};
use resource_efficiency_guest::*;
hyperflux_fluxos::entry!(main);
fn main() {
    let ds = Arc::new(tpch_q1::load_dataset());
    let seconds = env("LP_SECONDS", 20);
    #[cfg(feature = "guarded-markers")]
    let guarded = env("TRACE", 0) != 0;
    let mut handles = Vec::new();
    let all = Arc::new(hyperflux_fluxos::sync::Mutex::new(Vec::new()));
    serial_println!("LP_READY");
    for i in 0..8 {
        let ds = ds.clone();
        let all = all.clone();
        handles.push(
            spawn_closure(Box::new(move || {
                let (lo, hi) = tpch_q1_common::partition_bounds(ds.rows, 8, i);
                let start = Instant::now();
                let mut records = Vec::with_capacity(10000);
                while start.elapsed() < Duration::from_secs(seconds) {
                    #[cfg(feature = "guarded-markers")]
                    let (a, av) = if guarded { marker() } else { (tsc(), vcpu()) };
                    #[cfg(not(feature = "guarded-markers"))]
                    let a = tsc();
                    #[cfg(not(feature = "guarded-markers"))]
                    let av = vcpu();
                    let result = tpch_q1::scan_chunk(&ds, lo, hi);
                    core::hint::black_box(result);
                    #[cfg(feature = "guarded-markers")]
                    let (b, bv) = if guarded { marker() } else { (tsc(), vcpu()) };
                    #[cfg(not(feature = "guarded-markers"))]
                    let b = tsc();
                    #[cfg(not(feature = "guarded-markers"))]
                    let bv = vcpu();
                    if records.len() == 500000 {
                        panic!("LP record overflow");
                    }
                    records.push((a, b, av, bv));
                }
                all.lock().push((i, hi - lo, records));
            }))
            .unwrap(),
        );
    }
    for h in handles {
        h.join();
    }
    let all = all.lock();
    export(format_args!(
        "PACKED_LP,6,{}\n",
        all.iter().map(|(_, _, r)| r.len()).sum::<usize>()
    ));
    let mut previous = [0u64; 6];
    let mut packed = Vec::new();
    for (i, n, records) in all.iter() {
        for (a, b, av, bv) in records {
            pack_row(
                &[*i as u64, *a, *b, *av as u64, *bv as u64, *n as u64],
                &mut previous,
                &mut packed,
            );
            if packed.len() > 65536 {
                export_packed(&packed);
                packed.clear();
            }
        }
    }
    export_packed(&packed);
    export(format_args!("PACKED_END\n"));
    serial_println!("LP_DONE");
}
