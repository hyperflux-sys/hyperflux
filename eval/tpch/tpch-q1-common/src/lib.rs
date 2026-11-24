//! Shared TPC-H Q1 kernel and wire protocol.
//!
//! This crate is deliberately system-API free. FluxOS and Linux/Firecracker
//! adapters provide dataset loading, TCP I/O, timestamps, and thread spawning;
//! the scan kernel, partitioning, reduction, and Q1 wire format live here.

#![cfg_attr(not(test), no_std)]

extern crate alloc;

use alloc::vec::Vec;

pub const Q1_PORT: u16 = 9091;
pub const Q1_REQUEST_LEN: usize = 12;
pub const Q1_REPLY_LEN: usize = 264;
pub const SHUTDOWN_SENTINEL: u32 = 0xFFFF;

/// Q1 predicate: l_shipdate <= 1998-09-02 (= 1998-12-01 - 90 days).
pub const Q1_SHIPDATE_CUTOFF: u32 = 10_471;

/// Cooperative-yield cadence used by FluxOS adapters.
///
/// Keep this literal visible: the cooperative-only donor ablation depends on
/// bounded yield points in the scan loop.
pub const YIELD_EVERY: usize = 4096;

pub const N_GROUPS: usize = 4;
pub const GROUP_KEYS: [(u8, u8); N_GROUPS] =
    [(b'A', b'F'), (b'N', b'F'), (b'N', b'O'), (b'R', b'F')];

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
// One cache line each: where the scan's accumulators land on the worker's
// stack otherwise moves with unrelated code and changes scan speed by up to
// 23% between builds.
#[repr(align(64))]
pub struct AggAccum {
    pub sum_qty: u64,
    pub sum_base_price: u64,
    pub sum_disc_price: u64,
    pub sum_charge: u64,
    pub sum_disc: u64,
    pub count: u64,
}

pub struct Dataset {
    pub rows: usize,
    pub returnflag: Vec<u8>,
    pub linestatus: Vec<u8>,
    pub quantity: Vec<u64>,
    pub extendedprice: Vec<u64>,
    pub discount: Vec<u64>,
    pub tax: Vec<u64>,
    pub shipdate: Vec<u32>,
}

impl Dataset {
    pub fn validate(&self) -> Result<(), &'static str> {
        let rows = self.returnflag.len();
        if self.linestatus.len() != rows
            || self.quantity.len() != rows
            || self.extendedprice.len() != rows
            || self.discount.len() != rows
            || self.tax.len() != rows
            || self.shipdate.len() != rows
        {
            return Err("Q1 column row counts differ");
        }
        if self.rows != rows {
            return Err("Q1 Dataset.rows does not match column length");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Q1Request {
    pub query_id: u32,
    pub submit_tsc: u64,
}

#[inline]
pub fn build_q1_request(query_id: u32, submit_tsc: u64) -> [u8; Q1_REQUEST_LEN] {
    let mut buf = [0u8; Q1_REQUEST_LEN];
    buf[0..4].copy_from_slice(&query_id.to_le_bytes());
    buf[4..12].copy_from_slice(&submit_tsc.to_le_bytes());
    buf
}

#[inline]
pub fn parse_q1_request(buf: &[u8; Q1_REQUEST_LEN]) -> Q1Request {
    Q1Request {
        query_id: u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
        submit_tsc: u64::from_le_bytes([
            buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
        ]),
    }
}

#[inline(always)]
pub fn group_index(rf: u8, ls: u8) -> usize {
    match (rf, ls) {
        (b'A', b'F') => 0,
        (b'N', b'F') => 1,
        (b'N', b'O') => 2,
        (b'R', b'F') => 3,
        _ => N_GROUPS,
    }
}

#[inline]
pub fn merge_into(dst: &mut AggAccum, src: &AggAccum) {
    dst.sum_qty += src.sum_qty;
    dst.sum_base_price += src.sum_base_price;
    dst.sum_disc_price += src.sum_disc_price;
    dst.sum_charge += src.sum_charge;
    dst.sum_disc += src.sum_disc;
    dst.count += src.count;
}

#[inline]
pub fn worker_count_from_max_vcpus(max_vcpus: usize) -> usize {
    max_vcpus.max(1)
}

#[inline]
pub fn partition_bounds(rows: usize, workers: usize, worker_id: usize) -> (usize, usize) {
    let workers = workers.max(1);
    let rows_per_worker = rows.div_ceil(workers);
    let start = worker_id.saturating_mul(rows_per_worker).min(rows);
    let end = start.saturating_add(rows_per_worker).min(rows);
    (start, end)
}

pub fn scan_chunk(ds: &Dataset, start: usize, end: usize) -> [AggAccum; N_GROUPS] {
    scan_chunk_with_yield(ds, start, end, || {})
}

pub fn scan_chunk_with_yield<F>(
    ds: &Dataset,
    start: usize,
    end: usize,
    mut yield_fn: F,
) -> [AggAccum; N_GROUPS]
where
    F: FnMut(),
{
    let mut acc = [AggAccum::default(); N_GROUPS];
    let mut row = start;
    let end = end.min(ds.rows);
    while row < end {
        if row != start && (row - start) % YIELD_EVERY == 0 {
            yield_fn();
        }

        if ds.shipdate[row] <= Q1_SHIPDATE_CUTOFF {
            let g = group_index(ds.returnflag[row], ds.linestatus[row]);
            if g < N_GROUPS {
                let ep = ds.extendedprice[row];
                let qty = ds.quantity[row];
                let disc = ds.discount[row];
                let tax = ds.tax[row];
                let disc_factor = 100u64.wrapping_sub(disc);
                let tax_factor = 100u64.wrapping_add(tax);

                acc[g].sum_qty += qty;
                acc[g].sum_base_price += ep;
                acc[g].sum_disc_price += ep * disc_factor;
                acc[g].sum_charge += ep * disc_factor * tax_factor;
                acc[g].sum_disc += disc;
                acc[g].count += 1;
            }
        }

        row += 1;
    }
    acc
}

pub fn merge_partials(partials: &[[AggAccum; N_GROUPS]]) -> [AggAccum; N_GROUPS] {
    let mut result = [AggAccum::default(); N_GROUPS];
    for partial in partials {
        for g in 0..N_GROUPS {
            merge_into(&mut result[g], &partial[g]);
        }
    }
    result
}

pub fn build_q1_reply(
    buf: &mut [u8; Q1_REPLY_LEN],
    query_id: u32,
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
    groups: &[AggAccum; N_GROUPS],
) {
    let mut off = 0usize;
    write_u32(buf, &mut off, query_id);
    write_u64(buf, &mut off, submit_tsc);
    write_u64(buf, &mut off, exec_start_tsc);
    write_u64(buf, &mut off, exec_end_tsc);
    write_u64(buf, &mut off, reply_tsc);
    write_u32(buf, &mut off, N_GROUPS as u32);

    for g in 0..N_GROUPS {
        let a = &groups[g];
        let (rf, ls) = GROUP_KEYS[g];
        buf[off] = rf;
        buf[off + 1] = ls;
        buf[off + 2] = 0;
        buf[off + 3] = 0;
        off += 4;
        write_u32(buf, &mut off, 0);
        write_u64(buf, &mut off, a.sum_qty);
        write_u64(buf, &mut off, a.sum_base_price);
        write_u64(buf, &mut off, a.sum_disc_price);
        write_u64(buf, &mut off, a.sum_charge);
        write_u64(buf, &mut off, a.sum_disc);
        write_u64(buf, &mut off, a.count);
    }
    debug_assert_eq!(off, Q1_REPLY_LEN);
}

#[inline]
fn write_u32(buf: &mut [u8], off: &mut usize, v: u32) {
    buf[*off..*off + 4].copy_from_slice(&v.to_le_bytes());
    *off += 4;
}

#[inline]
fn write_u64(buf: &mut [u8], off: &mut usize, v: u64) {
    buf[*off..*off + 8].copy_from_slice(&v.to_le_bytes());
    *off += 8;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_dataset(rows: usize) -> Dataset {
        let mut returnflag = Vec::with_capacity(rows);
        let mut linestatus = Vec::with_capacity(rows);
        let mut quantity = Vec::with_capacity(rows);
        let mut extendedprice = Vec::with_capacity(rows);
        let mut discount = Vec::with_capacity(rows);
        let mut tax = Vec::with_capacity(rows);
        let mut shipdate = Vec::with_capacity(rows);

        for i in 0..rows {
            let (rf, ls) = GROUP_KEYS[i % N_GROUPS];
            returnflag.push(rf);
            linestatus.push(ls);
            quantity.push(((i % 50) as u64 + 1) * 100);
            extendedprice.push(((i % 10_000) as u64 + 900) * 100);
            discount.push((i % 11) as u64);
            tax.push((i % 9) as u64);
            shipdate.push(if i % 2 == 0 {
                Q1_SHIPDATE_CUTOFF
            } else {
                Q1_SHIPDATE_CUTOFF + 1
            });
        }

        Dataset {
            rows,
            returnflag,
            linestatus,
            quantity,
            extendedprice,
            discount,
            tax,
            shipdate,
        }
    }

    #[test]
    fn partition_and_merge_equals_full_scan() {
        let ds = make_dataset(10_000);
        let full = scan_chunk(&ds, 0, ds.rows);

        for workers in [1usize, 2, 4, 8] {
            let mut partials = Vec::new();
            for worker in 0..workers {
                let (start, end) = partition_bounds(ds.rows, workers, worker);
                partials.push(scan_chunk(&ds, start, end));
            }
            assert_eq!(merge_partials(&partials), full, "workers={workers}");
        }
    }

    #[test]
    fn request_roundtrip() {
        let req = build_q1_request(17, 1234);
        assert_eq!(
            parse_q1_request(&req),
            Q1Request {
                query_id: 17,
                submit_tsc: 1234
            }
        );
    }
}

