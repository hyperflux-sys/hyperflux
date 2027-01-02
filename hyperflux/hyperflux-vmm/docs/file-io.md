# How VMs read files

Read this before you change `attached_dir.rs`, `file_io.rs` or `waiting_threads.rs`, or when
you choose a core for `--io-core`.

A guest sees directories of the host, read-only. There is no disk image and no filesystem in
the guest: a program asks the host for a file by its path, and gets the data straight into its
own buffer. The calls and their rules are in
[`hyperflux_common::attached_dir`](../../hyperflux-common/src/attached_dir.rs).

## Who does the work

A call is a few steps: find the path, describe the file, read it part by part. Each step works
the same way for everybody, so whoever cannot go on hands the rest to the next one.

| Who | Does | If it has to wait |
| --- | --- | --- |
| The thread of the vCPU | everything that is in the memory of the host | gives the call away at once |
| The driver, one thread for all VMs | opening and reading on local filesystems, through io_uring | the kernel waits, and the driver goes on with other calls |
| Threads that sleep | what io_uring cannot do | one thread sleeps for each call |

The thread of the vCPU never sleeps, because it would keep a core that it does not use. It
asks the kernel only in ways that fail instead of waiting: `RESOLVE_CACHED` and
`RWF_NOWAIT`. Most calls end there. A read that fails was still worth the attempt, because the
kernel has started the disk by then. So the core of the VM does a large part of the work, and
the driver only waits for the disk and copies the data.

The threads that sleep are for listing a directory, for filesystems where already asking for
the size of a file can take long (network filesystems, FUSE, overlay), and for a path that
leads to another mount, which has to be checked afterwards. They do all of it if the host has
no io_uring.

While a call waits, the thread of the guest that made it sleeps in FluxOS, and the vCPU runs
others or gives up its core. At the end, the response is in the memory of the guest and a bit
in its `HostEvents` is set. This wakes nobody. Fluxion sees the bit as waiting work and decides
which core the VM gets, as for any other work.

## The driver

- **Why one thread.** To tell the kernel what to read takes a few microseconds, and the disk
  does the rest. With names that are in memory, one core read 89,000 small files per second
  from an NVMe disk through io_uring, and 67,000 with 32 sleeping threads (Xeon Gold 5420+,
  Linux 7.0). One thread per VM would not read faster, and would need a core for each.
- **The kernel has threads too.** To look up a name that is not in memory, io_uring uses a
  thread of the kernel that sleeps. With many of those, the advantage is small: 58,000 against
  54,000 files per second. They count as threads of Fluxion and use the same core.
- **Waking it costs a system call.** So whoever adds a call only writes to the eventfd if the
  driver sleeps.
- **Fairness.** The kernel works on at most 32 calls of a VM at a time, and on 128 KiB of each.
  The rest waits in a queue per VM. So a VM that reads large files does not fill the queue of
  the disk for the others.

## Which core

`fluxion --io-core N` gives the driver, the threads that sleep, and those of the kernel a core
of their own, which no VM gets. Without it they share the control core, and never use the core
of the dataplane. That is enough for most hosts. Here one VM with 8 vCPUs and 64 threads reads
4 KiB at a time from an NVMe disk (Xeon Gold 5420+, Linux 7.0):

| Where the driver runs | Reads per second |
| --- | --- |
| On the control core | 240,000 |
| On a core of its own | 290,000 |
| The same program on Linux, without a driver | 425,000 |

During such reading, commands such as `list` and `create` took as long as without it, in both
cases.

So one core is the limit for very many small reads. Sleeping threads on all cores that no VM
had reached 370,000, but a host has such cores only as long as its VMs do not need them. For
large reads, copying costs the most: a core can take about 20,000 reads of 128 KiB per second,
2.7 GB/s.

## Rules

- No step may affect anything outside of the directory. A path is opened with
  `RESOLVE_BENEATH`, and with `O_PATH`, unless it has to be a directory. Only if that is a
  regular file it is opened for reading, because to open something else can have effects.
- The host writes data only to the heap of the guest, and checks the address before the first
  step. It reads the request once, because the guest can change it at any time.
- A call keeps the memory of the guest and its files as long as the kernel may use them. So
  a VM can end while the disk still reads for it. Nothing new starts for it, and its memory is
  not used for another VM.
- The driver may not sleep, and may not do anything long. It works for all VMs.
