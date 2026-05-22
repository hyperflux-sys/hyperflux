//! Shared x264-like encode workload core and wire protocol.
//!
//! This is not a full H.264 bitstream writer. It intentionally extracts the
//! compute-heavy encode path shape from x264 for benchmark use: macroblock
//! analysis, integer-pel motion search, intra prediction, 4x4 transform,
//! quantization, CAVLC-like residual costing, reconstruction, and deblocking.
//! Platform adapters own only TCP I/O, timestamps, and thread spawning.

#![no_std]

extern crate alloc;
#[cfg(test)]
extern crate std;

use alloc::vec;
use core::str;

pub const DEFAULT_PORT: u16 = 9095;
pub const DEFAULT_MAX_CONNECTIONS: usize = 4096;
pub const DEFAULT_WIDTH: u16 = 352;
pub const DEFAULT_HEIGHT: u16 = 288;
pub const DEFAULT_FRAMES: u16 = 8;
pub const DEFAULT_QP: u8 = 26;
pub const DEFAULT_SEARCH_RANGE: u8 = 16;
pub const DEFAULT_WORKERS: usize = 0;
pub const MAX_DIMENSION: u16 = 1920;
pub const MAX_FRAMES_PER_REQUEST: u16 = 240;

pub const REQUEST_MAGIC: u32 = 0x4832_3651; // H26Q
pub const REPLY_MAGIC: u32 = 0x4832_3652; // H26R
pub const PROTOCOL_VERSION: u32 = 1;
pub const REQUEST_LEN: usize = 40;
pub const REPLY_LEN: usize = 72;
pub const SHUTDOWN_SENTINEL: u32 = 0xFFFF;

/// Cooperative-yield cadence used by FluxOS adapters.
///
/// Keep this literal visible: best-effort donors need bounded yield points in
/// long encode requests when the cooperative-only baseline is exercised.
pub const YIELD_EVERY_MACROBLOCKS: u64 = 64;

const KEYINT: u32 = 30;
const INTRA_LAMBDA: u32 = 12;
const INTER_LAMBDA: u32 = 4;
const MAX_QP: u8 = 42;
const MIN_QP: u8 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    pub port: u16,
    pub max_connections: usize,
    pub workers: usize,
    pub default_width: u16,
    pub default_height: u16,
    pub default_frames: u16,
    pub default_qp: u8,
    pub default_search_range: u8,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            port: DEFAULT_PORT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            workers: DEFAULT_WORKERS,
            default_width: DEFAULT_WIDTH,
            default_height: DEFAULT_HEIGHT,
            default_frames: DEFAULT_FRAMES,
            default_qp: DEFAULT_QP,
            default_search_range: DEFAULT_SEARCH_RANGE,
        }
    }
}

pub fn parse_run_cfg(bytes: &[u8]) -> Result<RunConfig, &'static str> {
    let text = str::from_utf8(bytes).map_err(|_| "run.cfg is not utf-8")?;
    let mut cfg = RunConfig::default();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            return Err("run.cfg line must be key=value");
        };
        let key = key.trim();
        let value = value.trim();
        match key {
            "port" => cfg.port = parse_u16(value).ok_or("invalid port")?,
            "max_connections" => {
                cfg.max_connections = parse_usize(value).ok_or("invalid max_connections")?
            }
            "workers" => cfg.workers = parse_usize(value).ok_or("invalid workers")?,
            "default_width" => cfg.default_width = parse_u16(value).ok_or("invalid width")?,
            "default_height" => cfg.default_height = parse_u16(value).ok_or("invalid height")?,
            "default_frames" => cfg.default_frames = parse_u16(value).ok_or("invalid frames")?,
            "default_qp" => cfg.default_qp = parse_u8(value).ok_or("invalid qp")?,
            "default_search_range" => {
                cfg.default_search_range = parse_u8(value).ok_or("invalid search_range")?
            }
            _ => return Err("unknown run.cfg key"),
        }
    }
    cfg.port = cfg.port.max(1);
    cfg.max_connections = cfg.max_connections.max(1);
    cfg.default_width = normalize_dimension(cfg.default_width);
    cfg.default_height = normalize_dimension(cfg.default_height);
    cfg.default_frames = cfg.default_frames.clamp(1, MAX_FRAMES_PER_REQUEST);
    cfg.default_qp = cfg.default_qp.clamp(MIN_QP, MAX_QP);
    cfg.default_search_range = cfg.default_search_range.clamp(1, 64);
    Ok(cfg)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodeRequest {
    pub request_id: u32,
    pub width: u16,
    pub height: u16,
    pub frames: u16,
    pub qp: u8,
    pub search_range: u8,
    pub seed: u64,
    pub submit_tsc: u64,
    pub flags: u32,
}

impl EncodeRequest {
    pub fn from_run_config(request_id: u32, submit_tsc: u64, seed: u64, cfg: RunConfig) -> Self {
        Self {
            request_id,
            width: cfg.default_width,
            height: cfg.default_height,
            frames: cfg.default_frames,
            qp: cfg.default_qp,
            search_range: cfg.default_search_range,
            seed,
            submit_tsc,
            flags: 0,
        }
    }

    pub fn normalized(self) -> Self {
        Self {
            width: normalize_dimension(self.width),
            height: normalize_dimension(self.height),
            frames: self.frames.clamp(1, MAX_FRAMES_PER_REQUEST),
            qp: self.qp.clamp(MIN_QP, MAX_QP),
            search_range: self.search_range.clamp(1, 64),
            ..self
        }
    }

    pub fn macroblocks_per_frame(self) -> u64 {
        let req = self.normalized();
        ((req.width as u64) / 16) * ((req.height as u64) / 16)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodeReply {
    pub request_id: u32,
    pub status: u32,
    pub width: u16,
    pub height: u16,
    pub frames: u32,
    pub macroblocks: u64,
    pub encoded_bytes: u64,
    pub checksum: u64,
    pub exec_start_tsc: u64,
    pub exec_end_tsc: u64,
    pub reply_tsc: u64,
}

impl EncodeReply {
    pub fn from_stats(
        req: EncodeRequest,
        stats: EncodeStats,
        exec_start_tsc: u64,
        exec_end_tsc: u64,
        reply_tsc: u64,
    ) -> Self {
        let req = req.normalized();
        Self {
            request_id: req.request_id,
            status: 0,
            width: req.width,
            height: req.height,
            frames: stats.frames,
            macroblocks: stats.macroblocks,
            encoded_bytes: stats.encoded_bytes,
            checksum: stats.checksum,
            exec_start_tsc,
            exec_end_tsc,
            reply_tsc,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EncodeStats {
    pub frames: u32,
    pub macroblocks: u64,
    pub intra_macroblocks: u64,
    pub inter_macroblocks: u64,
    pub luma_blocks: u64,
    pub chroma_blocks: u64,
    pub nonzero_coeffs: u64,
    pub sad: u64,
    pub satd: u64,
    pub encoded_bits: u64,
    pub encoded_bytes: u64,
    pub checksum: u64,
}

impl EncodeStats {
    pub fn merge(&mut self, other: Self) {
        self.frames = self.frames.saturating_add(other.frames);
        self.macroblocks = self.macroblocks.saturating_add(other.macroblocks);
        self.intra_macroblocks = self
            .intra_macroblocks
            .saturating_add(other.intra_macroblocks);
        self.inter_macroblocks = self
            .inter_macroblocks
            .saturating_add(other.inter_macroblocks);
        self.luma_blocks = self.luma_blocks.saturating_add(other.luma_blocks);
        self.chroma_blocks = self.chroma_blocks.saturating_add(other.chroma_blocks);
        self.nonzero_coeffs = self.nonzero_coeffs.saturating_add(other.nonzero_coeffs);
        self.sad = self.sad.saturating_add(other.sad);
        self.satd = self.satd.saturating_add(other.satd);
        self.encoded_bits = self.encoded_bits.saturating_add(other.encoded_bits);
        self.encoded_bytes = self.encoded_bits.div_ceil(8);
        self.checksum = mix64(self.checksum ^ other.checksum);
    }
}

pub fn build_request(req: EncodeRequest) -> [u8; REQUEST_LEN] {
    let req = req.normalized();
    let mut buf = [0u8; REQUEST_LEN];
    let mut off = 0usize;
    write_u32(&mut buf, &mut off, REQUEST_MAGIC);
    write_u32(&mut buf, &mut off, req.request_id);
    write_u16(&mut buf, &mut off, req.width);
    write_u16(&mut buf, &mut off, req.height);
    write_u16(&mut buf, &mut off, req.frames);
    buf[off] = req.qp;
    off += 1;
    buf[off] = req.search_range;
    off += 1;
    write_u64(&mut buf, &mut off, req.seed);
    write_u64(&mut buf, &mut off, req.submit_tsc);
    write_u32(&mut buf, &mut off, req.flags);
    write_u32(&mut buf, &mut off, PROTOCOL_VERSION);
    debug_assert_eq!(off, REQUEST_LEN);
    buf
}

pub fn parse_request(buf: &[u8; REQUEST_LEN]) -> Result<EncodeRequest, &'static str> {
    let mut off = 0usize;
    if read_u32(buf, &mut off) != REQUEST_MAGIC {
        return Err("bad request magic");
    }
    let request_id = read_u32(buf, &mut off);
    let width = read_u16(buf, &mut off);
    let height = read_u16(buf, &mut off);
    let frames = read_u16(buf, &mut off);
    let qp = buf[off];
    off += 1;
    let search_range = buf[off];
    off += 1;
    let seed = read_u64(buf, &mut off);
    let submit_tsc = read_u64(buf, &mut off);
    let flags = read_u32(buf, &mut off);
    let version = read_u32(buf, &mut off);
    if version != PROTOCOL_VERSION {
        return Err("unsupported protocol version");
    }
    Ok(EncodeRequest {
        request_id,
        width,
        height,
        frames,
        qp,
        search_range,
        seed,
        submit_tsc,
        flags,
    }
    .normalized())
}

pub fn build_reply(reply: EncodeReply) -> [u8; REPLY_LEN] {
    let mut buf = [0u8; REPLY_LEN];
    let mut off = 0usize;
    write_u32(&mut buf, &mut off, REPLY_MAGIC);
    write_u32(&mut buf, &mut off, reply.request_id);
    write_u32(&mut buf, &mut off, reply.status);
    write_u16(&mut buf, &mut off, reply.width);
    write_u16(&mut buf, &mut off, reply.height);
    write_u32(&mut buf, &mut off, reply.frames);
    write_u64(&mut buf, &mut off, reply.macroblocks);
    write_u64(&mut buf, &mut off, reply.encoded_bytes);
    write_u64(&mut buf, &mut off, reply.checksum);
    write_u64(&mut buf, &mut off, reply.exec_start_tsc);
    write_u64(&mut buf, &mut off, reply.exec_end_tsc);
    write_u64(&mut buf, &mut off, reply.reply_tsc);
    write_u32(&mut buf, &mut off, PROTOCOL_VERSION);
    debug_assert_eq!(off, REPLY_LEN);
    buf
}

pub fn parse_reply(buf: &[u8; REPLY_LEN]) -> Result<EncodeReply, &'static str> {
    let mut off = 0usize;
    if read_u32(buf, &mut off) != REPLY_MAGIC {
        return Err("bad reply magic");
    }
    let request_id = read_u32(buf, &mut off);
    let status = read_u32(buf, &mut off);
    let width = read_u16(buf, &mut off);
    let height = read_u16(buf, &mut off);
    let frames = read_u32(buf, &mut off);
    let macroblocks = read_u64(buf, &mut off);
    let encoded_bytes = read_u64(buf, &mut off);
    let checksum = read_u64(buf, &mut off);
    let exec_start_tsc = read_u64(buf, &mut off);
    let exec_end_tsc = read_u64(buf, &mut off);
    let reply_tsc = read_u64(buf, &mut off);
    let version = read_u32(buf, &mut off);
    if version != PROTOCOL_VERSION {
        return Err("unsupported protocol version");
    }
    Ok(EncodeReply {
        request_id,
        status,
        width,
        height,
        frames,
        macroblocks,
        encoded_bytes,
        checksum,
        exec_start_tsc,
        exec_end_tsc,
        reply_tsc,
    })
}

pub fn worker_count(configured: usize, requested: usize) -> usize {
    if requested == 0 {
        configured.max(1)
    } else {
        requested.max(1)
    }
}

pub fn encode_partition(req: EncodeRequest, worker_id: usize, workers: usize) -> EncodeStats {
    encode_partition_with_yield(req, worker_id, workers, || {})
}

pub fn encode_partition_with_yield<F>(
    req: EncodeRequest,
    worker_id: usize,
    workers: usize,
    mut yield_fn: F,
) -> EncodeStats
where
    F: FnMut(),
{
    let req = req.normalized();
    let workers = workers.max(1);
    let worker_id = worker_id.min(workers - 1);
    let (first_frame, last_frame) = partition_bounds(req.frames as usize, workers, worker_id);
    if first_frame >= last_frame {
        return EncodeStats::default();
    }

    let width = req.width as usize;
    let height = req.height as usize;
    let frame_len = width * height;
    let mut prev = vec![128u8; frame_len];
    let mut src = vec![0u8; frame_len];
    let mut recon = vec![0u8; frame_len];
    if first_frame > 0 {
        generate_luma(&mut prev, width, height, first_frame as u32 - 1, req.seed);
    }

    let mut stats = EncodeStats::default();
    let mut yielded_at = 0u64;
    for frame_idx in first_frame..last_frame {
        generate_luma(&mut src, width, height, frame_idx as u32, req.seed);
        let intra = frame_idx == 0 || (frame_idx as u32).is_multiple_of(KEYINT);
        encode_frame(
            req,
            frame_idx as u32,
            &src,
            &prev,
            &mut recon,
            intra,
            &mut stats,
            &mut yielded_at,
            &mut yield_fn,
        );
        deblock_luma(&mut recon, width, height);
        core::mem::swap(&mut prev, &mut recon);
        stats.frames = stats.frames.saturating_add(1);
    }
    stats.encoded_bytes = stats.encoded_bits.div_ceil(8);
    stats
}

pub fn merge_stats(partials: &[EncodeStats]) -> EncodeStats {
    let mut out = EncodeStats::default();
    for stats in partials {
        out.merge(*stats);
    }
    out
}

pub fn partition_bounds(total: usize, workers: usize, worker_id: usize) -> (usize, usize) {
    let workers = workers.max(1);
    let per_worker = total.div_ceil(workers);
    let start = worker_id.saturating_mul(per_worker).min(total);
    let end = start.saturating_add(per_worker).min(total);
    (start, end)
}

#[allow(clippy::too_many_arguments)]
fn encode_frame<F>(
    req: EncodeRequest,
    frame_idx: u32,
    src: &[u8],
    prev: &[u8],
    recon: &mut [u8],
    force_intra: bool,
    stats: &mut EncodeStats,
    yielded_at: &mut u64,
    yield_fn: &mut F,
) where
    F: FnMut(),
{
    let width = req.width as usize;
    let height = req.height as usize;
    let mb_w = width / 16;
    let mb_h = height / 16;
    for mb_y in 0..mb_h {
        for mb_x in 0..mb_w {
            if stats.macroblocks.saturating_sub(*yielded_at) >= YIELD_EVERY_MACROBLOCKS {
                *yielded_at = stats.macroblocks;
                yield_fn();
            }
            encode_macroblock(
                req,
                frame_idx,
                src,
                prev,
                recon,
                mb_x,
                mb_y,
                force_intra,
                stats,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_macroblock(
    req: EncodeRequest,
    frame_idx: u32,
    src: &[u8],
    prev: &[u8],
    recon: &mut [u8],
    mb_x: usize,
    mb_y: usize,
    force_intra: bool,
    stats: &mut EncodeStats,
) {
    let width = req.width as usize;
    let height = req.height as usize;
    let x = mb_x * 16;
    let y = mb_y * 16;
    let mut intra_pred = [0u8; 256];
    let (intra_mode, intra_cost) =
        best_intra_16x16(src, recon, width, height, x, y, &mut intra_pred);

    let mut pred = intra_pred;
    let mut chosen_inter = false;
    let mut mv = (0i16, 0i16);
    let mut chosen_cost = intra_cost.saturating_add(INTRA_LAMBDA * intra_mode as u32);

    if !force_intra {
        let inter = search_inter_16x16(src, prev, width, height, x, y, req.search_range as i32);
        if inter.cost < chosen_cost {
            chosen_inter = true;
            mv = (inter.mx as i16, inter.my as i16);
            chosen_cost = inter.cost;
            fill_inter_prediction(prev, width, x, y, inter.mx, inter.my, &mut pred);
        }
    }

    let qstep = qstep_from_qp(req.qp);
    let mut mb_bits = if chosen_inter {
        12
    } else {
        18 + intra_mode as u64
    };
    if chosen_inter {
        mb_bits = mb_bits
            .saturating_add(ue_bits(mv.0.unsigned_abs() as u32) as u64)
            .saturating_add(ue_bits(mv.1.unsigned_abs() as u32) as u64);
    }

    let mut mb_checksum = mix64(
        ((frame_idx as u64) << 32)
            ^ ((mb_x as u64) << 16)
            ^ mb_y as u64
            ^ ((mv.0 as i64 as u64) << 1)
            ^ mv.1 as i64 as u64,
    );

    for by in 0..4 {
        for bx in 0..4 {
            let block = process_luma_4x4(src, recon, width, x, y, bx, by, &pred, qstep);
            stats.nonzero_coeffs = stats.nonzero_coeffs.saturating_add(block.nonzero as u64);
            stats.satd = stats.satd.saturating_add(block.satd as u64);
            mb_bits = mb_bits.saturating_add(block.bits as u64);
            mb_checksum = mix64(mb_checksum ^ block.checksum);
        }
    }
    let chroma = process_chroma_mb(req, frame_idx, mb_x, mb_y, qstep);
    stats.nonzero_coeffs = stats.nonzero_coeffs.saturating_add(chroma.nonzero as u64);
    stats.satd = stats.satd.saturating_add(chroma.satd as u64);
    mb_bits = mb_bits.saturating_add(chroma.bits as u64);
    mb_checksum = mix64(mb_checksum ^ chroma.checksum);

    stats.macroblocks = stats.macroblocks.saturating_add(1);
    stats.luma_blocks = stats.luma_blocks.saturating_add(16);
    stats.chroma_blocks = stats.chroma_blocks.saturating_add(8);
    stats.encoded_bits = stats.encoded_bits.saturating_add(mb_bits);
    stats.sad = stats.sad.saturating_add(chosen_cost as u64);
    if chosen_inter {
        stats.inter_macroblocks = stats.inter_macroblocks.saturating_add(1);
    } else {
        stats.intra_macroblocks = stats.intra_macroblocks.saturating_add(1);
    }
    stats.checksum = mix64(stats.checksum ^ mb_checksum ^ mb_bits);
}

#[derive(Clone, Copy)]
struct SearchResult {
    mx: i32,
    my: i32,
    cost: u32,
}

fn search_inter_16x16(
    src: &[u8],
    prev: &[u8],
    width: usize,
    height: usize,
    x: usize,
    y: usize,
    range: i32,
) -> SearchResult {
    const HEX2: [(i32, i32); 6] = [(-1, -2), (-2, 0), (-1, 2), (1, 2), (2, 0), (1, -2)];
    const SQUARE1: [(i32, i32); 8] = [
        (0, -1),
        (0, 1),
        (-1, 0),
        (1, 0),
        (-1, -1),
        (-1, 1),
        (1, -1),
        (1, 1),
    ];
    let mut best = SearchResult {
        mx: 0,
        my: 0,
        cost: inter_cost(src, prev, width, height, x, y, 0, 0),
    };
    let mut improved = true;
    let mut iters = 0;
    while improved && iters < 16 {
        improved = false;
        iters += 1;
        for (dx, dy) in HEX2 {
            let mx = best.mx + dx;
            let my = best.my + dy;
            if mx.abs() > range || my.abs() > range {
                continue;
            }
            let cost = inter_cost(src, prev, width, height, x, y, mx, my);
            if cost < best.cost {
                best = SearchResult { mx, my, cost };
                improved = true;
            }
        }
    }
    for (dx, dy) in SQUARE1 {
        let mx = best.mx + dx;
        let my = best.my + dy;
        if mx.abs() > range || my.abs() > range {
            continue;
        }
        let cost = inter_cost(src, prev, width, height, x, y, mx, my);
        if cost < best.cost {
            best = SearchResult { mx, my, cost };
        }
    }
    best
}

#[allow(clippy::too_many_arguments)]
fn inter_cost(
    src: &[u8],
    prev: &[u8],
    width: usize,
    height: usize,
    x: usize,
    y: usize,
    mx: i32,
    my: i32,
) -> u32 {
    let px = x as i32 + mx;
    let py = y as i32 + my;
    if px < 0 || py < 0 || px + 16 > width as i32 || py + 16 > height as i32 {
        return u32::MAX / 2;
    }
    let px = px as usize;
    let py = py as usize;
    let mut sad = 0u32;
    for row in 0..16 {
        let s = (y + row) * width + x;
        let r = (py + row) * width + px;
        for col in 0..16 {
            sad = sad.saturating_add(abs_diff(src[s + col], prev[r + col]) as u32);
        }
    }
    sad.saturating_add((mx.unsigned_abs() + my.unsigned_abs()).saturating_mul(INTER_LAMBDA))
}

fn fill_inter_prediction(
    prev: &[u8],
    width: usize,
    x: usize,
    y: usize,
    mx: i32,
    my: i32,
    out: &mut [u8; 256],
) {
    let px = (x as i32 + mx).max(0) as usize;
    let py = (y as i32 + my).max(0) as usize;
    for row in 0..16 {
        let src_off = (py + row) * width + px;
        let dst_off = row * 16;
        out[dst_off..dst_off + 16].copy_from_slice(&prev[src_off..src_off + 16]);
    }
}

fn best_intra_16x16(
    src: &[u8],
    recon: &[u8],
    width: usize,
    height: usize,
    x: usize,
    y: usize,
    out: &mut [u8; 256],
) -> (usize, u32) {
    let mut best_mode = 0usize;
    let mut best_cost = u32::MAX;
    let mut candidate = [0u8; 256];
    for mode in 0..4 {
        fill_intra_prediction(recon, width, height, x, y, mode, &mut candidate);
        let cost = satd_16x16(src, width, x, y, &candidate);
        let cost = cost.saturating_add(INTRA_LAMBDA * mode as u32);
        if cost < best_cost {
            best_cost = cost;
            best_mode = mode;
            *out = candidate;
        }
    }
    (best_mode, best_cost)
}

fn fill_intra_prediction(
    recon: &[u8],
    width: usize,
    _height: usize,
    x: usize,
    y: usize,
    mode: usize,
    out: &mut [u8; 256],
) {
    let has_top = y > 0;
    let has_left = x > 0;
    let mut top = [128u8; 16];
    let mut left = [128u8; 16];
    if has_top {
        let off = (y - 1) * width + x;
        top.copy_from_slice(&recon[off..off + 16]);
    }
    if has_left {
        for row in 0..16 {
            left[row] = recon[(y + row) * width + x - 1];
        }
    }
    let dc = if has_top && has_left {
        ((top.iter().map(|v| *v as u32).sum::<u32>()
            + left.iter().map(|v| *v as u32).sum::<u32>()
            + 16)
            / 32) as u8
    } else if has_top {
        ((top.iter().map(|v| *v as u32).sum::<u32>() + 8) / 16) as u8
    } else if has_left {
        ((left.iter().map(|v| *v as u32).sum::<u32>() + 8) / 16) as u8
    } else {
        128
    };
    for row in 0..16 {
        for col in 0..16 {
            out[row * 16 + col] = match mode {
                0 => dc,
                1 => top[col],
                2 => left[row],
                _ => {
                    let a = top[col] as u16;
                    let b = left[row] as u16;
                    (a + b).div_ceil(2) as u8
                }
            };
        }
    }
}

#[derive(Clone, Copy, Default)]
struct BlockStats {
    nonzero: u32,
    satd: u32,
    bits: u32,
    checksum: u64,
}

#[allow(clippy::too_many_arguments)]
fn process_luma_4x4(
    src: &[u8],
    recon: &mut [u8],
    width: usize,
    mb_x: usize,
    mb_y: usize,
    bx: usize,
    by: usize,
    pred: &[u8; 256],
    qstep: i32,
) -> BlockStats {
    let x = mb_x + bx * 4;
    let y = mb_y + by * 4;
    let mut residual = [0i32; 16];
    let mut pred_block = [0u8; 16];
    for row in 0..4 {
        for col in 0..4 {
            let i = row * 4 + col;
            let p = pred[(by * 4 + row) * 16 + bx * 4 + col];
            pred_block[i] = p;
            residual[i] = src[(y + row) * width + x + col] as i32 - p as i32;
        }
    }
    let satd = hadamard_satd_4x4(&residual);
    let mut coeffs = fdct_4x4(&residual);
    let mut nonzero = 0u32;
    let mut bits = 3u32;
    let mut checksum = 0u64;
    for coeff in &mut coeffs {
        let q = quantize(*coeff, qstep);
        if q != 0 {
            nonzero += 1;
            bits = bits.saturating_add(signed_level_bits(q));
        }
        checksum = mix64(checksum ^ q as i64 as u64);
        *coeff = q * qstep;
    }
    bits = bits.saturating_add(cavlc_side_bits(&coeffs, nonzero));
    let rec_res = idct_4x4(&coeffs);
    for row in 0..4 {
        for col in 0..4 {
            let i = row * 4 + col;
            let v = pred_block[i] as i32 + rec_res[i];
            recon[(y + row) * width + x + col] = clamp_u8(v);
        }
    }
    BlockStats {
        nonzero,
        satd,
        bits,
        checksum,
    }
}

fn process_chroma_mb(
    req: EncodeRequest,
    frame_idx: u32,
    mb_x: usize,
    mb_y: usize,
    qstep: i32,
) -> BlockStats {
    let mut total = BlockStats::default();
    for plane in 0..2u32 {
        for by in 0..2usize {
            for bx in 0..2usize {
                let mut residual = [0i32; 16];
                for row in 0..4usize {
                    for col in 0..4usize {
                        let x = mb_x * 8 + bx * 4 + col;
                        let y = mb_y * 8 + by * 4 + row;
                        let sample = chroma_sample(req.seed, frame_idx, plane, x as u32, y as u32);
                        residual[row * 4 + col] = sample as i32 - 128;
                    }
                }
                let satd = hadamard_satd_4x4(&residual);
                let mut coeffs = fdct_4x4(&residual);
                let mut nonzero = 0u32;
                let mut bits = 2u32;
                let mut checksum = 0u64;
                for coeff in &mut coeffs {
                    let q = quantize(*coeff, qstep);
                    if q != 0 {
                        nonzero += 1;
                        bits = bits.saturating_add(signed_level_bits(q));
                    }
                    checksum = mix64(checksum ^ q as i64 as u64);
                }
                total.nonzero = total.nonzero.saturating_add(nonzero);
                total.satd = total.satd.saturating_add(satd);
                total.bits = total
                    .bits
                    .saturating_add(bits.saturating_add(cavlc_side_bits(&coeffs, nonzero)));
                total.checksum = mix64(total.checksum ^ checksum);
            }
        }
    }
    total
}

fn fdct_4x4(input: &[i32; 16]) -> [i32; 16] {
    let mut tmp = [0i32; 16];
    for y in 0..4 {
        let s0 = input[y * 4] + input[y * 4 + 3];
        let s1 = input[y * 4 + 1] + input[y * 4 + 2];
        let s2 = input[y * 4 + 1] - input[y * 4 + 2];
        let s3 = input[y * 4] - input[y * 4 + 3];
        tmp[y * 4] = s0 + s1;
        tmp[y * 4 + 1] = s3 + s2;
        tmp[y * 4 + 2] = s0 - s1;
        tmp[y * 4 + 3] = s3 - s2;
    }
    let mut out = [0i32; 16];
    for x in 0..4 {
        let s0 = tmp[x] + tmp[12 + x];
        let s1 = tmp[4 + x] + tmp[8 + x];
        let s2 = tmp[4 + x] - tmp[8 + x];
        let s3 = tmp[x] - tmp[12 + x];
        out[x] = s0 + s1;
        out[4 + x] = s3 + s2;
        out[8 + x] = s0 - s1;
        out[12 + x] = s3 - s2;
    }
    out
}

fn idct_4x4(input: &[i32; 16]) -> [i32; 16] {
    let mut tmp = [0i32; 16];
    for x in 0..4 {
        let s0 = input[x] + input[8 + x];
        let s1 = input[x] - input[8 + x];
        let s2 = (input[4 + x] >> 1) - input[12 + x];
        let s3 = input[4 + x] + (input[12 + x] >> 1);
        tmp[x] = s0 + s3;
        tmp[4 + x] = s1 + s2;
        tmp[8 + x] = s1 - s2;
        tmp[12 + x] = s0 - s3;
    }
    let mut out = [0i32; 16];
    for y in 0..4 {
        let s0 = tmp[y * 4] + tmp[y * 4 + 2];
        let s1 = tmp[y * 4] - tmp[y * 4 + 2];
        let s2 = (tmp[y * 4 + 1] >> 1) - tmp[y * 4 + 3];
        let s3 = tmp[y * 4 + 1] + (tmp[y * 4 + 3] >> 1);
        out[y * 4] = (s0 + s3 + 32) >> 6;
        out[y * 4 + 1] = (s1 + s2 + 32) >> 6;
        out[y * 4 + 2] = (s1 - s2 + 32) >> 6;
        out[y * 4 + 3] = (s0 - s3 + 32) >> 6;
    }
    out
}

fn hadamard_satd_4x4(input: &[i32; 16]) -> u32 {
    let mut tmp = [0i32; 16];
    for y in 0..4 {
        let a0 = input[y * 4] + input[y * 4 + 3];
        let a1 = input[y * 4 + 1] + input[y * 4 + 2];
        let a2 = input[y * 4 + 1] - input[y * 4 + 2];
        let a3 = input[y * 4] - input[y * 4 + 3];
        tmp[y * 4] = a0 + a1;
        tmp[y * 4 + 1] = a3 + a2;
        tmp[y * 4 + 2] = a0 - a1;
        tmp[y * 4 + 3] = a3 - a2;
    }
    let mut sum = 0u32;
    for x in 0..4 {
        let a0 = tmp[x] + tmp[12 + x];
        let a1 = tmp[4 + x] + tmp[8 + x];
        let a2 = tmp[4 + x] - tmp[8 + x];
        let a3 = tmp[x] - tmp[12 + x];
        sum = sum
            .saturating_add((a0 + a1).unsigned_abs())
            .saturating_add((a3 + a2).unsigned_abs())
            .saturating_add((a0 - a1).unsigned_abs())
            .saturating_add((a3 - a2).unsigned_abs());
    }
    (sum + 1) >> 1
}

fn satd_16x16(src: &[u8], width: usize, x: usize, y: usize, pred: &[u8; 256]) -> u32 {
    let mut total = 0u32;
    for by in 0..4 {
        for bx in 0..4 {
            let mut residual = [0i32; 16];
            for row in 0..4 {
                for col in 0..4 {
                    let sx = x + bx * 4 + col;
                    let sy = y + by * 4 + row;
                    let p = pred[(by * 4 + row) * 16 + bx * 4 + col];
                    residual[row * 4 + col] = src[sy * width + sx] as i32 - p as i32;
                }
            }
            total = total.saturating_add(hadamard_satd_4x4(&residual));
        }
    }
    total
}

fn deblock_luma(frame: &mut [u8], width: usize, height: usize) {
    for y in 1..height - 1 {
        if y % 16 == 0 {
            for x in 0..width {
                let off = y * width + x;
                let a = frame[off - width] as u16;
                let b = frame[off] as u16;
                frame[off - width] = ((3 * a + b + 2) / 4) as u8;
                frame[off] = ((a + 3 * b + 2) / 4) as u8;
            }
        }
    }
    for x in 1..width - 1 {
        if x % 16 == 0 {
            for y in 0..height {
                let off = y * width + x;
                let a = frame[off - 1] as u16;
                let b = frame[off] as u16;
                frame[off - 1] = ((3 * a + b + 2) / 4) as u8;
                frame[off] = ((a + 3 * b + 2) / 4) as u8;
            }
        }
    }
}

fn generate_luma(out: &mut [u8], width: usize, height: usize, frame_idx: u32, seed: u64) {
    let obj_x =
        ((frame_idx as usize * 7) + ((seed as usize) & 31)) % width.saturating_sub(48).max(1);
    let obj_y = ((frame_idx as usize * 5) + (((seed >> 8) as usize) & 31))
        % height.saturating_sub(48).max(1);
    for y in 0..height {
        for x in 0..width {
            let idx = y * width + x;
            let texture = ((x * 3 + y * 5 + frame_idx as usize * 11) & 0xff) as u8;
            let grain = (mix64(seed ^ frame_idx as u64 ^ idx as u64) & 0x1f) as u8;
            let mut v = texture.wrapping_add(grain);
            if x >= obj_x && x < obj_x + 48 && y >= obj_y && y < obj_y + 48 {
                v = v.saturating_add(72);
            }
            out[idx] = v;
        }
    }
}

fn chroma_sample(seed: u64, frame_idx: u32, plane: u32, x: u32, y: u32) -> u8 {
    let base = (x.wrapping_mul(9))
        .wrapping_add(y.wrapping_mul(13))
        .wrapping_add(frame_idx.wrapping_mul(3))
        .wrapping_add(plane.wrapping_mul(41));
    let noise = (mix64(seed ^ ((x as u64) << 32) ^ y as u64 ^ ((plane as u64) << 48)) & 0x3f) as u8;
    (base as u8).wrapping_add(noise)
}

fn normalize_dimension(v: u16) -> u16 {
    let v = if v == 0 { 16 } else { v };
    let v = v.clamp(16, MAX_DIMENSION);
    (v / 16).max(1) * 16
}

fn qstep_from_qp(qp: u8) -> i32 {
    let base = [10, 11, 13, 14, 16, 18][(qp % 6) as usize];
    let shift = (qp / 6).min(8);
    base << shift
}

fn quantize(coeff: i32, qstep: i32) -> i32 {
    if coeff >= 0 {
        (coeff + qstep / 2) / qstep
    } else {
        -((-coeff + qstep / 2) / qstep)
    }
}

fn cavlc_side_bits(coeffs: &[i32; 16], nonzero: u32) -> u32 {
    if nonzero == 0 {
        return 1;
    }
    let mut total_zeros = 0u32;
    let mut trailing_ones = 0u32;
    let mut seen_nonzero = false;
    for coeff in coeffs.iter().rev() {
        if *coeff == 0 {
            if seen_nonzero {
                total_zeros += 1;
            }
        } else {
            seen_nonzero = true;
            if coeff.unsigned_abs() == 1 && trailing_ones < 3 {
                trailing_ones += 1;
            }
        }
    }
    ue_bits(nonzero) + ue_bits(total_zeros) + trailing_ones * 2 + 1
}

fn signed_level_bits(v: i32) -> u32 {
    let mag = v.unsigned_abs();
    ue_bits(mag) + 1
}

fn ue_bits(v: u32) -> u32 {
    let code_num = v.saturating_add(1);
    let leading = 32 - code_num.leading_zeros();
    leading.saturating_mul(2).saturating_sub(1)
}

#[inline]
fn clamp_u8(v: i32) -> u8 {
    v.clamp(0, 255) as u8
}

#[inline]
fn abs_diff(a: u8, b: u8) -> u8 {
    a.abs_diff(b)
}

pub fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn parse_u16(s: &str) -> Option<u16> {
    s.parse::<u16>().ok()
}

fn parse_u8(s: &str) -> Option<u8> {
    s.parse::<u8>().ok()
}

fn parse_usize(s: &str) -> Option<usize> {
    s.parse::<usize>().ok()
}

#[inline]
fn write_u16(buf: &mut [u8], off: &mut usize, v: u16) {
    buf[*off..*off + 2].copy_from_slice(&v.to_le_bytes());
    *off += 2;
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

#[inline]
fn read_u16(buf: &[u8], off: &mut usize) -> u16 {
    let v = u16::from_le_bytes([buf[*off], buf[*off + 1]]);
    *off += 2;
    v
}

#[inline]
fn read_u32(buf: &[u8], off: &mut usize) -> u32 {
    let v = u32::from_le_bytes([buf[*off], buf[*off + 1], buf[*off + 2], buf[*off + 3]]);
    *off += 4;
    v
}

#[inline]
fn read_u64(buf: &[u8], off: &mut usize) -> u64 {
    let v = u64::from_le_bytes([
        buf[*off],
        buf[*off + 1],
        buf[*off + 2],
        buf[*off + 3],
        buf[*off + 4],
        buf[*off + 5],
        buf[*off + 6],
        buf[*off + 7],
    ]);
    *off += 8;
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_reply_roundtrip() {
        let req = EncodeRequest {
            request_id: 7,
            width: 350,
            height: 281,
            frames: 0,
            qp: 60,
            search_range: 0,
            seed: 42,
            submit_tsc: 99,
            flags: 3,
        };
        let parsed = parse_request(&build_request(req)).unwrap();
        assert_eq!(parsed.width, 336);
        assert_eq!(parsed.height, 272);
        assert_eq!(parsed.frames, 1);
        assert_eq!(parsed.qp, MAX_QP);
        assert_eq!(parsed.search_range, 1);

        let stats = EncodeStats {
            frames: 1,
            macroblocks: 12,
            encoded_bytes: 345,
            checksum: 999,
            ..EncodeStats::default()
        };
        let reply = EncodeReply::from_stats(parsed, stats, 1, 2, 3);
        assert_eq!(parse_reply(&build_reply(reply)).unwrap(), reply);
    }

    #[test]
    fn small_encode_is_deterministic_and_nontrivial() {
        let req = EncodeRequest {
            request_id: 1,
            width: 64,
            height: 64,
            frames: 3,
            qp: 26,
            search_range: 8,
            seed: 1234,
            submit_tsc: 0,
            flags: 0,
        };
        let a = encode_partition(req, 0, 1);
        let b = encode_partition(req, 0, 1);
        assert_eq!(a, b);
        assert_eq!(a.frames, 3);
        assert_eq!(a.macroblocks, 48);
        assert!(a.encoded_bytes > 0);
        assert!(a.nonzero_coeffs > 0);
        assert_ne!(a.checksum, 0);
    }

    #[test]
    fn merged_partitions_cover_frames() {
        let req = EncodeRequest {
            request_id: 1,
            width: 64,
            height: 64,
            frames: 7,
            qp: 24,
            search_range: 4,
            seed: 9,
            submit_tsc: 0,
            flags: 0,
        };
        let partials = [
            encode_partition(req, 0, 3),
            encode_partition(req, 1, 3),
            encode_partition(req, 2, 3),
        ];
        let merged = merge_stats(&partials);
        assert_eq!(merged.frames, 7);
        assert_eq!(merged.macroblocks, req.macroblocks_per_frame() * 7);
        assert!(merged.encoded_bytes > 0);
    }

    #[test]
    fn config_parser_normalizes_defaults() {
        let cfg = parse_run_cfg(
            b"
            port=9095
            max_connections=128
            workers=4
            default_width=351
            default_height=288
            default_frames=4
            default_qp=26
            default_search_range=16
            ",
        )
        .unwrap();
        assert_eq!(cfg.workers, 4);
        assert_eq!(cfg.default_width, 336);
        assert_eq!(cfg.default_height, 288);
    }
}
