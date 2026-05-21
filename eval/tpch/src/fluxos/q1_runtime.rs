//! FluxOS runtime adapter for shared TPC-H Q1.

use alloc::boxed::Box;
pub use alloc::sync::Arc;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::{AttachedDirExt, AttachedFile, open_attached_dir, serial_println};

use tpch_q1_common::{
    AggAccum, Dataset, N_GROUPS, merge_partials, partition_bounds, scan_chunk_with_yield,
    worker_count_from_max_vcpus,
};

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

/// Run one Q1 request with one movable uThread per configured vCPU.
pub fn execute_q1(ds: &Arc<Dataset>) -> [AggAccum; N_GROUPS] {
    let n_workers = worker_count_from_max_vcpus(runtime::configured_vcpus());
    let mut slots: Vec<[AggAccum; N_GROUPS]> = (0..n_workers)
        .map(|_| [AggAccum::default(); N_GROUPS])
        .collect();
    let mut handles: Vec<hyperflux_fluxos::JoinHandle> = Vec::with_capacity(n_workers);

    for i in 0..n_workers {
        let slot_ptr = &mut slots[i] as *mut [AggAccum; N_GROUPS] as usize;
        let (start, end) = partition_bounds(ds.rows, n_workers, i);
        let ds_clone = Arc::clone(ds);
        let handle = hyperflux_fluxos::spawn_closure(Box::new(move || {
            let partial = scan_chunk(&ds_clone, start, end);
            unsafe {
                *(slot_ptr as *mut [AggAccum; N_GROUPS]) = partial;
            }
        }))
        .expect("spawn_closure failed");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }

    merge_partials(&slots)
}
