//! FluxOS runtime adapter for shared TPC-H Q1.

use alloc::boxed::Box;
pub use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::fluxos::{experimental, runtime};
use hyperflux_fluxos::{AttachedDirExt, AttachedFile, open_attached_dir, serial_println};

use tpch_q1_common::{
    AggAccum, Dataset, N_GROUPS, merge_partials, partition_bounds, scan_chunk_with_yield,
    worker_count_from_max_vcpus,
};

static Q1_PROFILE_EMITTED: AtomicUsize = AtomicUsize::new(0);

fn env_flag_enabled(name: &str) -> bool {
    runtime::env_var(name)
        .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
        .unwrap_or(false)
}

fn env_usize(name: &str, default: usize) -> usize {
    runtime::env_var(name)
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn q1_profile_index() -> Option<usize> {
    if !env_flag_enabled("HF_TPCH_Q1_PROFILE") {
        return None;
    }
    let idx = Q1_PROFILE_EMITTED.fetch_add(1, Ordering::AcqRel);
    if idx < env_usize("HF_TPCH_Q1_PROFILE_LIMIT", usize::MAX) {
        Some(idx)
    } else {
        None
    }
}

fn read_u8_col(f: &mut AttachedFile) -> Vec<u8> {
    let n = f.size() as usize;
    let mut buf = alloc::vec![0u8; n];
    f.read(&mut buf).expect("read u8 col");
    buf
}

fn read_u64_col(f: &mut AttachedFile) -> Vec<u64> {
    let n = (f.size() as usize) / 8;
    let mut raw = alloc::vec![0u8; n * 8];
    f.read(&mut raw).expect("read u64 col");
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let b: [u8; 8] = raw[i * 8..i * 8 + 8].try_into().unwrap();
        out.push(u64::from_le_bytes(b));
    }
    out
}

fn read_u32_col(f: &mut AttachedFile) -> Vec<u32> {
    let n = (f.size() as usize) / 4;
    let mut raw = alloc::vec![0u8; n * 4];
    f.read(&mut raw).expect("read u32 col");
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let b: [u8; 4] = raw[i * 4..i * 4 + 4].try_into().unwrap();
        out.push(u32::from_le_bytes(b));
    }
    out
}

pub fn load_dataset() -> Dataset {
    let dir = open_attached_dir("data").expect("open attached_dir 'data'");

    let returnflag = read_u8_col(&mut dir.open("/l_returnflag.bin").expect("l_returnflag.bin"));
    let linestatus = read_u8_col(&mut dir.open("/l_linestatus.bin").expect("l_linestatus.bin"));
    let quantity = read_u64_col(&mut dir.open("/l_quantity.bin").expect("l_quantity.bin"));
    let extendedprice = read_u64_col(
        &mut dir
            .open("/l_extendedprice.bin")
            .expect("l_extendedprice.bin"),
    );
    let discount = read_u64_col(&mut dir.open("/l_discount.bin").expect("l_discount.bin"));
    let tax = read_u64_col(&mut dir.open("/l_tax.bin").expect("l_tax.bin"));
    let shipdate = read_u32_col(&mut dir.open("/l_shipdate.bin").expect("l_shipdate.bin"));

    let rows = returnflag.len();
    let ds = Dataset {
        rows,
        returnflag,
        linestatus,
        quantity,
        extendedprice,
        discount,
        tax,
        shipdate,
    };
    ds.validate().expect("valid TPC-H Q1 dataset");
    serial_println!("tpch_q1: dataset loaded: {} rows", rows);
    ds
}

pub fn scan_chunk(ds: &Dataset, start: usize, end: usize) -> [AggAccum; N_GROUPS] {
    scan_chunk_with_yield(ds, start, end, || hyperflux_fluxos::yield_now())
}

fn execute_q1_inner(ds: &Arc<Dataset>, query_id: Option<u32>) -> [AggAccum; N_GROUPS] {
    let configured_vcpus = runtime::configured_vcpus();
    let n_workers = worker_count_from_max_vcpus(configured_vcpus);
    let profile_idx = query_id.and_then(|_| q1_profile_index());
    let profile = profile_idx.is_some();
    let cap_start = runtime::capacity();
    let request_vcpu_start = experimental::current_vcpu_id();
    let spawn_tsc = experimental::read_tsc_serialized();
    let mut slots: Vec<[AggAccum; N_GROUPS]> = (0..n_workers)
        .map(|_| [AggAccum::default(); N_GROUPS])
        .collect();
    let mut worker_start_vcpus: Vec<usize> = if profile {
        alloc::vec![usize::MAX; n_workers]
    } else {
        Vec::new()
    };
    let mut worker_end_vcpus: Vec<usize> = if profile {
        alloc::vec![usize::MAX; n_workers]
    } else {
        Vec::new()
    };
    let mut worker_start_tscs: Vec<u64> = if profile {
        alloc::vec![0u64; n_workers]
    } else {
        Vec::new()
    };
    let mut worker_end_tscs: Vec<u64> = if profile {
        alloc::vec![0u64; n_workers]
    } else {
        Vec::new()
    };
    let mut join_ready_before: Vec<u8> = if profile {
        alloc::vec![0u8; n_workers]
    } else {
        Vec::new()
    };
    let mut join_start_vcpus: Vec<usize> = if profile {
        alloc::vec![usize::MAX; n_workers]
    } else {
        Vec::new()
    };
    let mut join_end_vcpus: Vec<usize> = if profile {
        alloc::vec![usize::MAX; n_workers]
    } else {
        Vec::new()
    };
    let mut join_start_tscs: Vec<u64> = if profile {
        alloc::vec![0u64; n_workers]
    } else {
        Vec::new()
    };
    let mut join_end_tscs: Vec<u64> = if profile {
        alloc::vec![0u64; n_workers]
    } else {
        Vec::new()
    };
    let mut handles: Vec<hyperflux_fluxos::JoinHandle> = Vec::with_capacity(n_workers);

    for i in 0..n_workers {
        let slot_ptr = &mut slots[i] as *mut [AggAccum; N_GROUPS] as usize;
        let start_vcpu_ptr = if profile {
            &mut worker_start_vcpus[i] as *mut usize as usize
        } else {
            0
        };
        let end_vcpu_ptr = if profile {
            &mut worker_end_vcpus[i] as *mut usize as usize
        } else {
            0
        };
        let start_tsc_ptr = if profile {
            &mut worker_start_tscs[i] as *mut u64 as usize
        } else {
            0
        };
        let end_tsc_ptr = if profile {
            &mut worker_end_tscs[i] as *mut u64 as usize
        } else {
            0
        };
        let (start, end) = partition_bounds(ds.rows, n_workers, i);
        let ds_clone = Arc::clone(ds);
        let handle = hyperflux_fluxos::spawn_closure(Box::new(move || {
            if profile {
                unsafe {
                    *(start_tsc_ptr as *mut u64) = experimental::read_tsc_serialized();
                    *(start_vcpu_ptr as *mut usize) = experimental::current_vcpu_id();
                }
            }
            let partial = scan_chunk(&ds_clone, start, end);
            unsafe {
                *(slot_ptr as *mut [AggAccum; N_GROUPS]) = partial;
            }
            if profile {
                unsafe {
                    *(end_vcpu_ptr as *mut usize) = experimental::current_vcpu_id();
                    *(end_tsc_ptr as *mut u64) = experimental::read_tsc_serialized();
                }
            }
        }))
        .expect("spawn_closure failed");
        handles.push(handle);
    }

    for (i, handle) in handles.into_iter().enumerate() {
        if profile {
            join_ready_before[i] = u8::from(handle.is_finished());
            join_start_tscs[i] = experimental::read_tsc_serialized();
            join_start_vcpus[i] = experimental::current_vcpu_id();
        }
        handle.join();
        if profile {
            join_end_vcpus[i] = experimental::current_vcpu_id();
            join_end_tscs[i] = experimental::read_tsc_serialized();
        }
    }

    if let (Some(query_id), Some(profile_idx)) = (query_id, profile_idx) {
        let join_tsc = experimental::read_tsc_serialized();
        let cap_end = runtime::capacity();
        let request_vcpu_end = experimental::current_vcpu_id();
        serial_println!(
            "HF_TPCH_Q1_PROFILE query_id={} profile_idx={} configured_vcpus={} n_workers={} cap_start_active={} cap_end_active={} request_vcpu_start={} request_vcpu_end={} spawn_tsc={} join_tsc={} worker_start_vcpus={:?} worker_end_vcpus={:?} worker_start_tscs={:?} worker_end_tscs={:?} join_ready_before={:?} join_start_vcpus={:?} join_end_vcpus={:?} join_start_tscs={:?} join_end_tscs={:?}",
            query_id,
            profile_idx,
            configured_vcpus,
            n_workers,
            cap_start.active_vcpus,
            cap_end.active_vcpus,
            request_vcpu_start,
            request_vcpu_end,
            spawn_tsc,
            join_tsc,
            worker_start_vcpus,
            worker_end_vcpus,
            worker_start_tscs,
            worker_end_tscs,
            join_ready_before,
            join_start_vcpus,
            join_end_vcpus,
            join_start_tscs,
            join_end_tscs
        );
    }

    merge_partials(&slots)
}

/// Run one Q1 request with one movable uThread per configured vCPU.
pub fn execute_q1(ds: &Arc<Dataset>) -> [AggAccum; N_GROUPS] {
    execute_q1_inner(ds, None)
}

/// Run one request and emit gated per-request worker-placement diagnostics.
pub fn execute_q1_for_request(ds: &Arc<Dataset>, query_id: u32) -> [AggAccum; N_GROUPS] {
    execute_q1_inner(ds, Some(query_id))
}
