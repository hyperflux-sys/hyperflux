# Reading files

Reading a small file in a VM takes about ten times as long as on Linux. This benchmark
measures each step of it and shows where the time goes. The results below also say what
would make it faster, for whoever works on
[file I/O that does not block the vCPU](https://github.com/totoroyyb/hyperflux/issues/65).

It times the same calls on three levels:

| Level | What runs |
| --- | --- |
| `linux` | [`file-read`](guest/src/main.rs), a program on Rust's standard library, as a normal process |
| `host` | Only Fluxion's code for attached directories, called by [`attached_dir_steps`](../../hyperflux/hyperflux-vmm/examples/attached_dir_steps.rs) without a VM |
| `vm` | `file-read` in a VM, with the files in an attached directory |

`host` minus `linux` is what our code on the host adds. `vm` minus `host` is what leaving
the VM adds.

## Run

Needs `/dev/kvm` and idle cores, but neither root nor kFlux. Run it on a machine that does
nothing else, and [tune the host](../../docs/reproducing.md#5-tune-the-host) first.

```bash
bench/file-read/run.py --cores 2,4,6,8 --tree ~/linux
```

`--tree` is optional: any directory with many files, for example the source of Linux. All
of its files are read with one core, then with all cores. `--tree-cases 1:1 1:32` chooses
other numbers of CPUs and threads. `--cold` removes the files from the page cache before
each run, so that they come from the disk.

The results are in `results/file-read/<time>/`. The small files are made there too, so
`--out` also chooses the filesystem that is measured.

- `steps.tsv`: the median time of each step with one thread, from the page cache.
  `read-end` is the read that finds the end of the file, `all` is a whole file from open to
  close. `stat-root` leaves the VM but makes no system call. `cpuid` leaves the VM too, but
  the kernel of the host handles it and no program on the host runs.
- `tree.tsv`: the time to list the tree with one thread, and to read all of its files.

## Results

From 2027-01-01, with an Intel Xeon Gold 6240R, Linux 6.8 and ext4 on a SATA SSD. The VM
runs without Fluxion, whose bookkeeping around each system call is not measured here.

One file from the page cache, in µs:

| Size | Linux | Host code alone | VM |
| --- | --- | --- | --- |
| 1 KB | 3.6 | 12.6 | 47.3 |
| 16 KB | 5.1 | 14.3 | 48.7 |
| 64 KB | 11.6 | 20.9 | 55.1 |
| 256 KB | 41.5 | 51.6 | 85.4 |
| 1 MB | 162 | 178 | 215 |

All 86,618 files of Linux 6.12 (1.48 GB) from the page cache:

| | Linux | VM |
| --- | --- | --- |
| List, 1 thread | 84 ms | 336 ms |
| Read, 1 CPU | 0.55 s | 4.35 s |
| Read, 8 CPUs | 0.09 s | 0.56 s |

### Where the time goes

**Almost all of it is a fixed price for each file.** It hardly depends on the size, and
half of the files in this tree have less than 4 KB. Copying the data of a 16 KB file takes
less than 2 of the 48.7 µs, so faster copying would not help.

| Part of a 16 KB file | µs |
| --- | --- |
| What Linux needs as well | 5 |
| More system calls in our code on the host | 9 |
| Leaving the VM four times | 28 |
| The rest: the host's code is slower in a VM than alone | 6 |

1. **Every file leaves the VM four times:** to open it, to read it, to read again and learn
   that it is at its end, and to close it. Each time costs 7 µs before the host does
   anything useful.
2. **It is expensive because a program on the host has to answer.** An exit that the kernel
   handles alone takes 1.2 µs (`cpuid`). Of the 6 µs in between, 1.1 µs are one
   instruction that clears the branch predictor, against
   [VMSCAPE](https://docs.kernel.org/admin-guide/hw-vuln/vmscape.html). The kernel does this
   whenever a program runs on the host after the VM. The rest is spread over many small
   parts. Code that runs after this starts with an empty branch predictor, which is
   probably why the host's code is slower then.
3. **The host makes about nine system calls for each file, Linux four.** Opening makes
   five of them: `openat2` to find the file, `fstatfs` to keep the guest out of `/proc`,
   `statx` to see that it is a normal file, `open` to open it for reading, and `close` for
   the first one. `fstatfs` alone takes 2.8 µs, because ext4 adds up counters of all CPUs.
   Each `stat` pays for it as well.
4. **Listing has the same problem.** Each directory leaves the VM at least four times.

More vCPUs help as much as on Linux. Nothing that they share holds them up.

### From the disk, the number of reads in flight counts

The same tree when the data is not in the page cache, in seconds:

| CPUs | Threads | Linux | VM |
| --- | --- | --- | --- |
| 1 | 1 | 18.7 | 23.3 |
| 1 | 32 | 4.2 | 23.3 |
| 8 | 8 | 6.2 | 6.6 |
| 8 | 64 | 3.7 | 6.5 |

With one thread for each CPU, the disk is the limit and the VM is close to Linux. More
threads make Linux faster, but not the VM: a thread that waits for the disk keeps its vCPU,
so there are never more reads in flight than vCPUs.

## What would help

To see how much there is to gain, we tried these changes in a quick prototype, one on top of
the other. It is not in the repository. It leaves out checks that have to stay, so these are
limits, not promises.

| Change | 16 KB file | Tree, 1 CPU | Tree, 8 CPUs |
| --- | --- | --- | --- |
| Today | 48.9 µs | 4.36 s | 0.62 s |
| 1. No `fstatfs` | 46.1 µs | 4.12 s | 0.59 s |
| 2. Open each file once | 41.0 µs | 3.66 s | 0.49 s |
| 3. No second read to find the end | 31.5 µs | 2.89 s | 0.39 s |
| 4. Open, read and close in one exit | 16.5 µs | 1.60 s | 0.23 s |
| 5. 16 files in one exit | 6.7 µs | 0.76 s | 0.13 s |
| Linux | 5.1 µs | 0.55 s | 0.09 s |

So a VM can read files almost as fast as Linux. What is slow is how the guest asks for them.

**Small changes that keep today's design**

1. **`fstatfs`:** the next call, `statx`, already says which device the file is on. A file on
   the same device as the attached directory cannot be in `/proc`, if the directory itself
   is not. Only files on other devices need the check.
2. **The second open** is there because opening a named pipe or a device already has an
   effect. Linux 7.2 has two new flags for this case:
   [`OPENAT2_REGULAR`](https://man.archlinux.org/man/openat2.2) opens nothing but normal
   files, and `O_EMPTYPATH` opens a found file without the way through `/proc`. We have not
   tried them. Older kernels still need two opens.
3. **The read at the end:** the host can say in its answer that the file ends here, and the
   guest then answers the next read by itself. A file that grows in between is seen one read
   later. On the host, a read that reached the size of the file does not need a second
   `preadv2`.

**A larger change to the interface**

4. **Send the data along with the answer to `open`.** The guest offers a buffer, for example
   of 64 KB, which is enough for 97% of the files in this tree. If the file fits, the host
   closes it at once, and the guest needs no further exit. Programs do not have to change.
   To decide: the program then sees the file as it was when it was opened, and for a program
   that opens a file without reading it, the copy is wasted.
   The same works for directories.

**The ring of issue #65**

5. **Many requests without an exit for each.** Row 5 shows about what is left then. But the
   prototype does the work in the vCPU's own thread. With a ring, somebody else does it, and
   parking and waking the thread that waits costs extra. For a single small file from the
   page cache, one exit (row 4) can therefore stay faster. Only the ring, or another way to
   let the vCPU go on, helps with the disk: that is the second table above.

For large files, the copy is what counts, and a VM is at most a third slower than Linux from
1 MB on. Mapping the page cache into the guest would save the copy, but does nothing for
small files.

**What has to stay** in any design: paths cannot lead out of the attached directory, `/proc`
is never reachable, opening has no effect on pipes and devices, and the host writes only to
the guest's own heap. The code is in `attached_dir.rs` of
[`hyperflux-common`](../../hyperflux/hyperflux-common/src/attached_dir.rs) (interface),
[`hyperflux-vmm`](../../hyperflux/hyperflux-vmm/src/attached_dir.rs) (host) and
[`hyperflux-fluxos`](../../hyperflux/hyperflux-fluxos/src/attached_dir.rs) (guest), and the
part for the standard library in [`fs.rs`](../../hyperflux/hyperflux-fluxos/src/fs.rs).

We suggest this order: 1 and 3 first, because they are small and help every program. Then
4, which brings the most for small files. Then the ring, for the disk and for programs with
many threads.
