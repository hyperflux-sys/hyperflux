//! Host-side "fake guest" integration smoke tests for the `attached_dir` subsystem.
//!
//! These tests exercise multi-op sequences and larger data paths that are too
//! involved for the inline unit block. A real VM is NOT booted; instead, a
//! 32 MB `Vec<u8>` is used as fake guest memory — `handle_doorbell` writes
//! read data directly into it just as it would into real guest-physical memory.
//!
//! ## Test inventory
//!
//! | Test | What it verifies |
//! |------|-----------------|
//! | `test_smoke_three_files` | 1-byte, 4096-byte, 20 MB files; sub-chunk + exact-chunk + multi-chunk paths |
//! | `test_smoke_seek_and_partial_read` | read, seek back, read from different offset |
//! | `test_smoke_close_and_reopen` | RAII close + re-open from start |
//! | `test_smoke_230mb_byte_match` | 230 MB single-file read; byte-exact verification |
//!
//! # TODO (follow-up)
//! Promote to real-guest smoke once an `attached_dir_smoke` example binary is
//! built under `hyperflux-guest-apps/examples/`. This file stays as the
//! always-green host-side baseline.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use hyperflux_common::attached_dir::{
    ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_BLOCK_BASE, ATTACHED_DIR_REQUEST_OFFSET,
    ATTACHED_DIR_RESPONSE_OFFSET, AttachedDirError, AttachedDirRequest, MAX_CHUNK_SIZE, OP_CLOSE,
    OP_OPEN, OP_OPEN_DIR, OP_READ,
};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};
use hyperflux_vmm::{AttachedDirSpec, AttachedDirState};

// ── Constants ────────────────────────────────────────────────────────────────

const MEM_SIZE: u64 = 0x2000_0000; // 32 MB

fn heap_start() -> u64 {
    stack_pd_boundary(MEM_SIZE)
}
fn heap_end() -> u64 {
    net_region_base(MEM_SIZE)
}

// ── TempDir ──────────────────────────────────────────────────────────────────

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        use std::time::SystemTime;
        let ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path =
            std::env::temp_dir().join(format!("hf-ad-integ-{}-{}-{}", tag, std::process::id(), ns));
        fs::create_dir_all(&path).expect("tmpdir create");
        Self(path)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// ── Response ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
struct Resp {
    error: AttachedDirError,
    boh: u64,
    file_size: u64,
}

// ── Harness ──────────────────────────────────────────────────────────────────

struct Harness {
    scratch: Vec<u8>,
    state: Arc<AttachedDirState>,
}

impl Harness {
    fn new(specs: &[AttachedDirSpec]) -> Self {
        let mut scratch = vec![0u8; MEM_SIZE as usize];
        let state = AttachedDirState::new(specs, scratch.as_mut_ptr(), MEM_SIZE)
            .expect("AttachedDirState::new");
        Self { scratch, state }
    }

    fn with_dir(label: &str, dir: &TempDir) -> Self {
        Self::new(&[AttachedDirSpec {
            label: label.into(),
            host_path: dir.path().to_path_buf(),
        }])
    }

    fn issue(&mut self, req: AttachedDirRequest) -> Resp {
        let req_off = ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_REQUEST_OFFSET;
        unsafe {
            let dst = self.scratch.as_mut_ptr().add(req_off) as *mut AttachedDirRequest;
            core::ptr::write_unaligned(dst, req);
        }
        self.state.handle_doorbell();
        let resp_off = ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_RESPONSE_OFFSET;
        unsafe {
            let base = self.scratch.as_ptr().add(resp_off);
            let error_u32 = (base.add(4) as *const u32).read_unaligned();
            let boh = (base.add(8) as *const u64).read_unaligned();
            let file_size = (base.add(16) as *const u64).read_unaligned();
            Resp {
                error: AttachedDirError::from_u32(error_u32),
                boh,
                file_size,
            }
        }
    }

    fn guest_slice(&self, gpa: u64, len: usize) -> &[u8] {
        &self.scratch[gpa as usize..gpa as usize + len]
    }
}

// ── Request builders ─────────────────────────────────────────────────────────

fn req_open_dir(label: &str) -> AttachedDirRequest {
    let mut pb = [0u8; 256];
    let lb = label.as_bytes();
    pb[..lb.len()].copy_from_slice(lb);
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_OPEN_DIR,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle: 0,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: lb.len() as u16,
        _pad3: [0; 6],
        path_bytes: pb,
        _reserved: [0; 1744],
    }
}

fn req_open(dir_handle: u8, path: &str) -> AttachedDirRequest {
    let mut pb = [0u8; 256];
    let p = path.as_bytes();
    pb[..p.len()].copy_from_slice(p);
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_OPEN,
        _pad1: [0; 3],
        dir_handle,
        _pad2: [0; 3],
        file_handle: 0,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: p.len() as u16,
        _pad3: [0; 6],
        path_bytes: pb,
        _reserved: [0; 1744],
    }
}

fn req_read(file_handle: u32, offset: u64, len: u64, gpa: u64) -> AttachedDirRequest {
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_READ,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle,
        offset,
        len,
        guest_dst_gpa: gpa,
        path_len: 0,
        _pad3: [0; 6],
        path_bytes: [0; 256],
        _reserved: [0; 1744],
    }
}

fn req_close(file_handle: u32) -> AttachedDirRequest {
    AttachedDirRequest {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        op_kind: OP_CLOSE,
        _pad1: [0; 3],
        dir_handle: 0,
        _pad2: [0; 3],
        file_handle,
        offset: 0,
        len: 0,
        guest_dst_gpa: 0,
        path_len: 0,
        _pad3: [0; 6],
        path_bytes: [0; 256],
        _reserved: [0; 1744],
    }
}

// ── Pattern helpers ───────────────────────────────────────────────────────────

/// Deterministic byte at absolute file position `pos`.
/// Pattern: low byte of position — trivially verifiable, no seed needed.
#[inline]
fn expected_byte(pos: u64) -> u8 {
    pos as u8
}

/// Write `size` bytes of the deterministic pattern to `path`, using a 4 MB
/// staging buffer to keep peak memory low.
fn write_pattern_file(path: &Path, size: usize) {
    let mut f = File::create(path).expect("create pattern file");
    let buf_size = 4 * 1024 * 1024usize; // 4 MB staging buffer
    let mut buf = vec![0u8; buf_size.min(size)];
    let mut written = 0usize;
    while written < size {
        let chunk = (size - written).min(buf.len());
        for (i, byte) in buf.iter_mut().enumerate().take(chunk) {
            *byte = expected_byte((written + i) as u64);
        }
        f.write_all(&buf[..chunk]).expect("write pattern");
        written += chunk;
    }
    f.flush().expect("flush");
}

/// Verify that a slice matches the pattern at absolute file offsets `[start, start+len)`.
fn verify_pattern(data: &[u8], file_offset: u64) {
    for (i, &b) in data.iter().enumerate() {
        let expected = expected_byte(file_offset + i as u64);
        assert_eq!(
            b,
            expected,
            "byte mismatch at file offset {}  (got 0x{b:02x}, expected 0x{expected:02x})",
            file_offset + i as u64
        );
    }
}

// ── Helper: open a file through the subsystem ──────────────────────────────

fn open_file(h: &mut Harness, label: &str, path: &str) -> (u8, u32, u64) {
    let r_dir = h.issue(req_open_dir(label));
    assert_eq!(r_dir.error, AttachedDirError::Ok, "OP_OPEN_DIR failed");
    let dir_h = r_dir.boh as u8;

    let r_file = h.issue(req_open(dir_h, path));
    assert_eq!(
        r_file.error,
        AttachedDirError::Ok,
        "OP_OPEN({path}) failed: {:?}",
        r_file.error
    );
    (dir_h, r_file.boh as u32, r_file.file_size)
}

// ── Test: three-file smoke (1 B, 4 KiB, 20 MiB) ────────────────────────────

#[test]
fn test_smoke_three_files() {
    let d = TempDir::new("three");
    let sizes = [1usize, 4096, 20 * 1024 * 1024];

    for &sz in &sizes {
        write_pattern_file(&d.path().join(format!("f{sz}.bin")), sz);
    }

    let mut h = Harness::with_dir("data", &d);
    let gpa = heap_start();

    let start = Instant::now();
    for &total_size in &sizes {
        let (_, fh, fsize) = open_file(&mut h, "data", &format!("/f{total_size}.bin"));
        assert_eq!(
            fsize, total_size as u64,
            "file_size reported by OP_OPEN must match"
        );

        let mut read_total = 0u64;
        while read_total < total_size as u64 {
            let remaining = total_size as u64 - read_total;
            let chunk = remaining.min(MAX_CHUNK_SIZE as u64);
            let r = h.issue(req_read(fh, read_total, chunk, gpa));
            assert_eq!(r.error, AttachedDirError::Ok);
            let got = r.boh;
            assert!(got > 0, "should read >0 bytes before EOF");

            verify_pattern(h.guest_slice(gpa, got as usize), read_total);
            read_total += got;
        }
        assert_eq!(
            read_total, total_size as u64,
            "total bytes read must equal file size"
        );

        // Confirm EOF
        let r_eof = h.issue(req_read(fh, read_total, 1, gpa));
        assert_eq!(r_eof.boh, 0, "read past end should return 0 bytes");

        h.issue(req_close(fh));
    }

    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "three-file smoke took too long: {elapsed:?} (expected <500ms for sub-20MB files)"
    );
}

// ── Test: seek + partial read ─────────────────────────────────────────────────

#[test]
fn test_smoke_seek_and_partial_read() {
    let d = TempDir::new("seek");
    let size = 8192usize;
    write_pattern_file(&d.path().join("seq.bin"), size);

    let mut h = Harness::with_dir("data", &d);
    let (_, fh, _) = open_file(&mut h, "data", "/seq.bin");
    let gpa = heap_start();

    // Read from offset 0 for 256 bytes
    let r1 = h.issue(req_read(fh, 0, 256, gpa));
    assert_eq!(r1.boh, 256);
    verify_pattern(h.guest_slice(gpa, 256), 0);

    // Seek forward to offset 4096 (guest-local — just use that offset in the next OP_READ)
    let r2 = h.issue(req_read(fh, 4096, 512, gpa));
    assert_eq!(r2.boh, 512);
    verify_pattern(h.guest_slice(gpa, 512), 4096);

    // Read from end of file (partial): offset 8000, 200 bytes
    let r3 = h.issue(req_read(fh, 8000, 200, gpa));
    assert_eq!(
        r3.boh, 192,
        "only 192 bytes available from offset 8000 in an 8192-byte file"
    );
    verify_pattern(h.guest_slice(gpa, 192), 8000);

    h.issue(req_close(fh));
}

// ── Test: close + re-open ─────────────────────────────────────────────────────

#[test]
fn test_smoke_close_and_reopen() {
    let d = TempDir::new("reopen");
    let size = 1024usize;
    write_pattern_file(&d.path().join("x.bin"), size);

    let mut h = Harness::with_dir("data", &d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let gpa = heap_start();

    // First open: read 256 bytes
    let r1 = h.issue(req_open(dir_h, "/x.bin"));
    let fh1 = r1.boh as u32;
    let r = h.issue(req_read(fh1, 0, 256, gpa));
    assert_eq!(r.boh, 256);
    verify_pattern(h.guest_slice(gpa, 256), 0);

    // Close
    assert_eq!(h.issue(req_close(fh1)).error, AttachedDirError::Ok);

    // Re-open: position starts at 0 again
    let r2 = h.issue(req_open(dir_h, "/x.bin"));
    let fh2 = r2.boh as u32;
    let r = h.issue(req_read(fh2, 0, 256, gpa));
    assert_eq!(r.boh, 256);
    verify_pattern(h.guest_slice(gpa, 256), 0);

    h.issue(req_close(fh2));
}

// ── Test: 230 MB byte-match smoke ─────────────────────────────────────────────
//
// Creates a single 230 MiB file with a deterministic byte pattern, then reads
// it back in MAX_CHUNK_SIZE (16 MiB) chunks via handle_doorbell, asserting
// byte-exact content for every chunk.
//
// The same GPA (heap_start) is reused for every chunk — only one 32 MB scratch
// buffer is needed, regardless of the 230 MB file size.
//
// Timeout: 30s.

#[test]
fn test_smoke_230mb_byte_match() {
    const FILE_SIZE: usize = 230 * 1024 * 1024; // 241 172 480 bytes
    const CHUNK: usize = MAX_CHUNK_SIZE; // 16 MiB

    let d = TempDir::new("230mb");
    let file_path = d.path().join("large.bin");

    // ── Write 230 MiB with deterministic pattern ─────────────────────────────
    let write_start = Instant::now();
    write_pattern_file(&file_path, FILE_SIZE);
    let write_time = write_start.elapsed();

    // ── Set up harness and open the file ─────────────────────────────────────
    let mut h = Harness::with_dir("data", &d);
    let dir_h = h.issue(req_open_dir("data")).boh as u8;
    let r_open = h.issue(req_open(dir_h, "/large.bin"));
    assert_eq!(
        r_open.error,
        AttachedDirError::Ok,
        "OP_OPEN large.bin failed"
    );
    assert_eq!(r_open.file_size, FILE_SIZE as u64, "file_size must match");
    let fh = r_open.boh as u32;

    // GPA we reuse for every chunk — must fit within the 20 MiB heap window.
    // CHUNK (16 MiB) < heap_end - heap_start (20 MiB) ✓
    let gpa = heap_start();
    assert!(
        gpa + CHUNK as u64 <= heap_end(),
        "chunk GPA range [{gpa:#x}, {:#x}) must be inside heap [_, {:#x})",
        gpa + CHUNK as u64,
        heap_end()
    );

    // ── Chunk-by-chunk read + byte-exact verification ─────────────────────────
    let read_start = Instant::now();
    let mut file_offset = 0u64;
    while file_offset < FILE_SIZE as u64 {
        let remaining = FILE_SIZE as u64 - file_offset;
        let chunk = remaining.min(CHUNK as u64);

        let r = h.issue(req_read(fh, file_offset, chunk, gpa));
        assert_eq!(
            r.error,
            AttachedDirError::Ok,
            "OP_READ at offset {file_offset} failed: {:?}",
            r.error
        );
        let got = r.boh;
        assert!(
            got > 0,
            "OP_READ at offset {file_offset} returned 0 bytes (EOF too early)"
        );
        assert!(got <= chunk, "pread returned more bytes than requested");

        // Byte-exact match against the deterministic pattern
        verify_pattern(h.guest_slice(gpa, got as usize), file_offset);

        file_offset += got;
    }
    assert_eq!(
        file_offset, FILE_SIZE as u64,
        "total bytes read must equal 230 MiB"
    );

    // Confirm EOF
    let r_eof = h.issue(req_read(fh, FILE_SIZE as u64, 1, gpa));
    assert_eq!(
        r_eof.boh, 0,
        "read past end of 230 MiB file should return 0 bytes"
    );

    h.issue(req_close(fh));

    let read_time = read_start.elapsed();
    let total = write_time + read_time;
    assert!(
        total < Duration::from_secs(30),
        "230 MiB smoke took {total:?} (limit 30s; write={write_time:?}, read+verify={read_time:?})"
    );

    // Informational (visible in --nocapture mode)
    eprintln!("[230MB smoke] write={write_time:?}  read+verify={read_time:?}  total={total:?}");
}
