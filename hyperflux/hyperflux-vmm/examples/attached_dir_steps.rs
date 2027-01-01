//! Times the host side of reading files from an attached directory, without a VM: this
//! program makes the calls that a guest makes. See bench/file-read/README.md.
//!
//! Usage: attached_dir_steps FILES [ROUNDS]
//!
//! `FILES` has one directory for each size of file, whose name is the size in bytes.

use std::path::{Path, PathBuf};
use std::time::Instant;

use hyperflux_common::attached_dir::{
    ANY_DIR, AttachedDirCall, AttachedDirError, AttachedDirRequest, AttachedDirResponse, OP_CLOSE,
    OP_OPEN, OP_READ, OP_STAT,
};
use hyperflux_common::layout::stack_pd_boundary;
use hyperflux_vmm::{AttachedDirSpec, AttachedDirState, OnFixedCore};

const MEMORY: u64 = 512 << 20;
const CALL: usize = 0x1000;
const BUFFER: u64 = 2 << 20;

fn main() {
    let mut args = std::env::args().skip(1);
    let files = PathBuf::from(args.next().expect("FILES"));
    let rounds = args
        .next()
        .map_or(5, |rounds| rounds.parse().expect("ROUNDS"));

    let mut memory = vec![1_u8; MEMORY as usize];
    let spec = AttachedDirSpec {
        label: "files".into(),
        host_path: files.clone(),
    };
    let state = AttachedDirState::new(&[spec], memory.as_mut_ptr(), MEMORY).unwrap();
    let mut call = |request: AttachedDirRequest| -> AttachedDirResponse {
        let call = memory[CALL..].as_mut_ptr() as *mut AttachedDirCall;
        // SAFETY: the call is inside `memory`.
        unsafe { (&raw mut (*call).request).write_unaligned(request) };
        state.handle_doorbell(&(CALL as u32).to_le_bytes(), &mut OnFixedCore);
        let response = unsafe { (&raw const (*call).response).read_unaligned() };
        assert!(AttachedDirError::from_u32(response.error) == AttachedDirError::Ok);
        response
    };

    let mut root = Vec::new();
    for _ in 0..1000 * rounds {
        time(&mut root, || call(with_path(OP_STAT, "/")));
    }
    print("stat-root", 0, root);

    let mut sizes: Vec<u64> = names(&files).map(|name| name.parse().unwrap()).collect();
    sizes.sort();
    for size in sizes {
        let paths: Vec<String> = names(&files.join(size.to_string()))
            .map(|name| format!("/files/{size}/{name}"))
            .collect();
        let mut times: [Vec<u64>; 6] = Default::default();
        for round in 0..=rounds {
            if round == 1 {
                // The first round was to warm up.
                times.iter_mut().for_each(Vec::clear);
            }
            let [stat, open, read, end, close, all] = &mut times;
            for path in &paths {
                time(stat, || call(with_path(OP_STAT, path)));
            }
            for path in &paths {
                let start = Instant::now();
                let handle = time(open, || call(with_path(OP_OPEN, path))).value as u32;
                let mut read_at = |times: &mut Vec<u64>, offset| {
                    let mut request = AttachedDirRequest::new(OP_READ);
                    request.file_handle = handle;
                    request.offset = offset;
                    request.len = BUFFER;
                    request.guest_dst_gpa = stack_pd_boundary(MEMORY);
                    time(times, || call(request)).value
                };
                assert_eq!(read_at(read, 0), size);
                assert_eq!(read_at(end, size), 0);
                let mut request = AttachedDirRequest::new(OP_CLOSE);
                request.file_handle = handle;
                time(close, || call(request));
                all.push(start.elapsed().as_nanos() as u64);
            }
        }
        for (step, times) in ["stat", "open", "read", "read-end", "close", "all"]
            .iter()
            .zip(times)
        {
            print(step, size, times);
        }
    }
}

fn with_path(op_kind: u8, path: &str) -> AttachedDirRequest {
    let mut request = AttachedDirRequest::new(op_kind);
    request.dir_handle = ANY_DIR;
    request.set_path(path.as_bytes()).unwrap();
    request
}

fn names(directory: &Path) -> impl Iterator<Item = String> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
}

fn time<T>(times: &mut Vec<u64>, step: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = step();
    times.push(start.elapsed().as_nanos() as u64);
    result
}

fn print(step: &str, size: u64, mut times: Vec<u64>) {
    times.sort_unstable();
    let at = |percent: usize| times[times.len() * percent / 100];
    println!("step {step} {size} {} {}", at(50), at(90));
}
