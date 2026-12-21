#![no_std]
#![no_main]
extern crate alloc;
use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::sync::atomic::{AtomicU64, Ordering};
use hyperflux_fluxos::{net::TcpListener, spawn_closure};
use resource_efficiency_guest::*;
hyperflux_fluxos::entry!(main);
fn main() {
    assert_eq!(hyperflux_fluxos::fluxos::runtime::configured_vcpus(), 8);
    let listener = TcpListener::bind(9400, 4).unwrap();
    hyperflux_fluxos::serial_println!("HP_READY");
    let s = listener.accept().unwrap();
    loop {
        let req = recv::<3>(&s); // id, per-worker iterations, tracing
        if req[0] == u64::MAX {
            break;
        }
        let mut r = [0u64; WORDS];
        r[0] = req[0];
        r[1] = tsc();
        r[2] = vcpu() as u64;
        send(&s, &[req[0]]); // fetch controlled configuration
        let config = recv::<2>(&s);
        assert_eq!(config[0], req[0]);
        r[3] = tsc();
        r[4] = vcpu() as u64;
        let slots = Arc::new(core::array::from_fn::<_, 40, _>(|_| AtomicU64::new(0)));
        let mut handles = Vec::with_capacity(8);
        r[5] = tsc();
        r[6] = vcpu() as u64; // before first spawn, demand origin bound
        for i in 0..8 {
            let slots = slots.clone();
            let rounds = req[1];
            let trace = req[2] != 0;
            r[48 + i] = tsc();
            handles.push(
                spawn_closure(Box::new(move || {
                    if trace {
                        #[cfg(feature = "guarded-markers")]
                        {
                            let (t, v) = marker();
                            slots[i * 5].store(t, Ordering::Relaxed);
                            slots[i * 5 + 1].store(v as u64, Ordering::Relaxed);
                        }
                        #[cfg(not(feature = "guarded-markers"))]
                        {
                            slots[i * 5].store(tsc(), Ordering::Relaxed);
                            slots[i * 5 + 1].store(vcpu() as u64, Ordering::Relaxed);
                        }
                    }
                    let x = work(seed(i) ^ config[1], rounds);
                    slots[i * 5 + 4].store(x, Ordering::Relaxed);
                    if trace {
                        #[cfg(feature = "guarded-markers")]
                        {
                            let (t, v) = marker();
                            slots[i * 5 + 2].store(t, Ordering::Relaxed);
                            slots[i * 5 + 3].store(v as u64, Ordering::Relaxed);
                        }
                        #[cfg(not(feature = "guarded-markers"))]
                        {
                            slots[i * 5 + 2].store(tsc(), Ordering::Relaxed);
                            slots[i * 5 + 3].store(vcpu() as u64, Ordering::Relaxed);
                        }
                    }
                }))
                .expect("spawn"),
            );
            r[56 + i] = tsc();
        }
        for h in handles {
            h.join();
        }
        r[7] = tsc();
        for i in 0..8 {
            for j in 0..5 {
                r[8 + i * 5 + j] = slots[i * 5 + j].load(Ordering::Relaxed);
            }
        }
        send(&s, &r);
    }
    hyperflux_fluxos::serial_println!("HP_DONE");
}
