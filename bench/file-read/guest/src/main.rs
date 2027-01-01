//! Times what a program does to read files. The same program runs in a VM and on Linux.
//!
//! `FILES` is a directory with one directory for each size of file, whose name is the
//! size in bytes. `TREE` is any directory. Without one of them, its part is left out.

#[cfg(target_os = "fluxos")]
use hyperflux_fluxos as _;

use std::arch::x86_64::__cpuid;
use std::env;
use std::fs::{self, File};
use std::hint::black_box;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

/// More than what most source files need, as in a program that wants few calls.
const BUFFER: usize = 256 << 10;

fn main() {
    let rounds = number("ROUNDS", 5);
    if let Ok(files) = env::var("FILES") {
        time_steps(Path::new(&files), rounds);
    }
    if let Ok(tree) = env::var("TREE") {
        time_tree(Path::new(&tree), rounds, number("THREADS", 1));
    }
    println!("file-read: ok");
}

fn number(name: &str, default: usize) -> usize {
    env::var(name).map_or(default, |value| value.parse().expect(name))
}

/// The times of one step in nanoseconds.
#[derive(Default)]
struct Times(Vec<u64>);

impl Times {
    fn time<T>(&mut self, step: impl FnOnce() -> T) -> T {
        let start = Instant::now();
        let result = black_box(step());
        self.0.push(start.elapsed().as_nanos() as u64);
        result
    }

    fn print(mut self, step: &str, size: usize) {
        self.0.sort_unstable();
        let at = |percent: usize| self.0[self.0.len() * percent / 100];
        println!("step {step} {size} {} {}", at(50), at(90));
    }
}

/// Times each step for files of each size.
fn time_steps(files: &Path, rounds: usize) {
    let mut nothing = Times::default();
    (0..1000).for_each(|_| nothing.time(|| ()));
    nothing.print("nothing", 0);
    // In a VM, this leaves the VM, and the kernel of the host handles it alone.
    let mut kernel = Times::default();
    (0..1000 * rounds).for_each(|_| _ = kernel.time(|| __cpuid(0)));
    kernel.print("cpuid", 0);

    // In a VM, the host program answers this without a system call.
    let mut root = Times::default();
    (0..1000 * rounds).for_each(|_| _ = root.time(|| fs::metadata("/").unwrap()));
    root.print("stat-root", 0);

    let mut buffer = vec![1; 2 << 20];
    let mut sizes: Vec<usize> = names(files).map(|name| name.parse().unwrap()).collect();
    sizes.sort();
    for size in sizes {
        let directory = files.join(size.to_string());
        let paths: Vec<PathBuf> = names(&directory).map(|name| directory.join(name)).collect();
        let [mut stat, mut open, mut read, mut end, mut close, mut all] =
            [(); 6].map(|()| Times::default());
        for round in 0..=rounds {
            if round == 1 {
                // The first round was to warm up.
                for times in [
                    &mut stat, &mut open, &mut read, &mut end, &mut close, &mut all,
                ] {
                    times.0.clear();
                }
            }
            for path in &paths {
                stat.time(|| fs::metadata(path).unwrap());
            }
            for path in &paths {
                let start = Instant::now();
                let mut file = open.time(|| File::open(path).unwrap());
                assert_eq!(read.time(|| file.read(&mut buffer).unwrap()), size);
                assert_eq!(end.time(|| file.read(&mut buffer).unwrap()), 0);
                close.time(|| drop(file));
                all.0.push(start.elapsed().as_nanos() as u64);
            }
        }
        stat.print("stat", size);
        open.print("open", size);
        read.print("read", size);
        end.print("read-end", size);
        close.print("close", size);
        all.print("all", size);
    }
}

fn names(directory: &Path) -> impl Iterator<Item = String> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
}

/// Times listing all files in `tree` with one thread, and reading them with `threads`.
fn time_tree(tree: &Path, rounds: usize, threads: usize) {
    for _ in 0..rounds {
        let start = Instant::now();
        let mut files = Vec::new();
        let mut directories = vec![tree.to_path_buf()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(&directory).unwrap() {
                let entry = entry.unwrap();
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    directories.push(entry.path());
                } else if kind.is_file() {
                    files.push(entry.path());
                }
            }
        }
        let listed = start.elapsed();

        let start = Instant::now();
        let next = AtomicUsize::new(0);
        let bytes = AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    let mut buffer = vec![1; BUFFER];
                    let mut sum = 0;
                    while let Some(path) = files.get(next.fetch_add(1, Ordering::Relaxed)) {
                        let mut file = File::open(path).unwrap();
                        while let size @ 1.. = file.read(&mut buffer).unwrap() {
                            sum += size;
                        }
                    }
                    bytes.fetch_add(sum, Ordering::Relaxed);
                });
            }
        });
        println!(
            "tree {threads} {} {} {} {}",
            files.len(),
            bytes.into_inner(),
            listed.as_micros(),
            start.elapsed().as_micros()
        );
    }
}
