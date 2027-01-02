# FluxOS

Guest LibOS and runtime, built for `x86_64-unknown-none`, or for
`x86_64-unknown-fluxos` with the feature `std`. Public app APIs live in
`thread`, `sync`, `time`, `net`, `hint`, and `fluxos::runtime`. Keep probes and
allocator/scheduler internals under `fluxos::experimental`. Advisory task class
and parallelism hints remain metadata-only; do not promise enforcement.

## Scheduling and preemption

`src/sched.rs`, `src/percpu.rs`, `src/interrupts.rs`, and `src/context.rs` jointly
own scheduling and context transitions. Per-vCPU state uses GS after initialization;
early boot derives vCPU identity from the initial stack.

- Movable work on parked or yielded vCPUs must remain stealable. Hard-pinned work
  is not stolen, so it waits until the host wakes its vCPU: the queue metrics tell
  the host about ready threads. Local movable/pinned queue selection uses oldest
  `runnable_tsc` across the two heads.
- Only the vCPU on which a thread sleeps ends its timed wait. Before a vCPU reports
  that it parks or yields, it writes the first deadline to its `RuntimeYieldLane`, and
  the host wakes it then. A new way to stop a vCPU has to do the same. A vCPU whose
  threads all wait gives up its core, unless the first sleep ends within 100 µs. While
  the vCPU runs, the entry must never be later than the first deadline: the host
  interrupts a thread that computes past it.
- A thread's descriptor is freed when its last `ThreadRef` goes. Anything that stores
  a thread for another vCPU to use holds one, and whoever takes the thread out drops
  it after the wake. A wait removes its own entry from every list before it returns.
- All waits go through `sched::park_current`. It can return before the time is up and
  without a wake that was meant for this wait, for example when the vCPU loses its core.
  So code that waits looks at what it waits for, or at the clock, and parks again, as
  `time::sleep` does.
- Every vCPU takes the events of the whole VM (`host_events.rs`) in its scheduler loop and
  when it is interrupted. So a thread that waits for the host, for example for a file, does
  not depend on the vCPU on which it began to wait, and the vCPU reports nothing when it
  yields: the host knows its own events.
- A file call (`attached_dir::Call`) is on the stack of its thread and belongs to the host
  until `wake_finished_calls` has marked it as finished. The thread may not leave before,
  whatever it sees in the response.
- A call leaves the VM with `ring` or with `leave_to_host`. The second is only better for a
  read that has to wait while others could run; see
  [how VMs read files](../hyperflux-vmm/docs/file-io.md) before you use it for more.
- `file.rs` keeps what a call has brought beyond what the program wanted, until a millisecond
  after the call, because others can change the file. One thread at a time has access to it.
  The others do not wait, they ask the host.
- Each vCPU has a list of small files that the program has closed. The next call of that vCPU
  takes them along, whatever it is for.
- Any wait uses up `park_permit`, also when the wake was meant for another one. A wake
  that has to outlast other waits needs a flag of its own. That is why an unpark also
  sets `unparked`, which only `thread::park` and its variants clear.
- To look at a sibling's movable queue, read its entry in `SCAN_LINES` and its
  bit in `PARKED_DRAINING`, not the queue under its lock: idle vCPUs poll every
  sibling, and locking to look delays wakes. An entry can be stale; check again
  under the lock to steal. Do not add a scan that reads a sibling's `PerVcpu`:
  the CPU prefetches the lines after it, which hold the sibling's locks.
- A vCPU that executes again has been resumed by the host, so every return
  from a yield or park ends the wait (`end_wait`), whether or not an Activate
  came with it. A vCPU left marked as waiting has its movable queue drained by
  every running sibling.
- A thread that polls with `yield_to_ready()` and finds nothing ready on its
  vCPU takes one thread queued behind a running sibling's thread, unless that
  thread is itself polling. `Barrier::wait` polls this way, so finished
  participants run the ones still queued. Plain `yield_now()` does not take
  work over: a worker's periodic yields would move threads between vCPUs on
  every slice.
- Raise per-vCPU `preempt_count` through the GS-relative path before touching
  per-vCPU/tcache or Packet critical state. Spinlock acquisition masks local IRQs
  across the lock/preempt-disable transition; interrupts defer through
  `preempt_pending` while preemption is disabled.
- With preemption on, a thread can move to another vCPU between any two
  instructions. Do not read a field through `get_percpu()` there: read it with
  one GS-relative instruction, as `current_thread()` does, or disable preemption
  around the access.
- Async-save is valid only in coherent `Thread` ownership with the interrupted
  frame on the current thread stack. Scheduler and switching windows discard
  forced-preempt delivery and rely on host retry of a still-stale generation.
- Use IRQ-disabled context-switch variants for uThread-to-scheduler handoff,
  forced-preempt completion, and thread exit so interrupts cannot observe partial
  stack ownership. Async thread resumption uses the saved trap frame and `iretq`.
- An interrupted thread has had its turn: what became ready meanwhile runs first. So
  `queue_what_became_ready` ends the sleeps that are over and handles the received packets
  before the thread is queued again, also if the interrupt had to wait until the thread
  could be interrupted. It runs on the scheduler's stack while that thread is in no queue.
  If it waited for something that the thread holds, the vCPU would hang. So packet
  processing may lock a `SpinLock`, whose holder is not interrupted, but no `Mutex`.
- Forced preemption returns to the scheduler to consume the pending park request.
  Guest `ParkAck` establishes reclaim safety; voluntary `Yield` does not. There
  is no second guest parked status.
- The optional spinning-vCPU floor applies only to voluntary idle waits. Forced
  park/preemption bypasses it. Deferred-ready work normally re-enters the shared
  runqueue; the local handoff queue is an explicit diagnostic option.

## Boot and memory

`entry!(main)` clears BSS, initializes runtime state, and runs main as a uThread.
Applications using it must not define a second `_start` or panic handler; see
[guest apps](../hyperflux-guest-apps/AGENTS.md). A panic in any thread prints its message
and stops the whole VM.

When main returns, the program ends and its VM with it, by `src/ending.rs`: the other
threads stop at their next wait, FluxOS closes all connections, and the VM stays for up
to a second until the peers have received everything.

- Threads stop in `park_current`. Only the packet workers wait without it.
- Code that runs then must take no guest `Mutex`: a stopped thread may hold it.

[`fluxos.ld`](fluxos.ld) is the linker script for every guest. `build.rs` writes it
to `OUT_DIR` and adds that directory to the linker search path of each binary that
depends on FluxOS. `FLUXOS_LAYOUT_TEXT_PAD`, `FLUXOS_LAYOUT_DATA_PAD`, and
`FLUXOS_LAYOUT_BSS_PAD` (bytes, default 0, set at guest build time) shift code,
data, and BSS. Use them to check that a change performs the same wherever the
linker places things; never set them for normal builds.

State that several vCPUs write must not share a cache line with unrelated data,
or performance depends on what the linker puts next to it. Wrap such a static in
`hyperflux_common::cache::CachePadded`, and keep per-lane or per-vCPU state in
one padded struct per index rather than in parallel arrays. Mark a static that is
set once and then read on hot paths with
`#[unsafe(link_section = ".data.fluxos_read_mostly")]`; `fluxos.ld` gives those
cache lines of their own.

`FLUXOS_THREAD_STACK_KB` sets the size of all thread stacks when a guest is built: a
multiple of 4, at least 64, and 256 if it is not set. The guard page and thread-local
variables are part of it. A program that needs another size sets it in the
`.cargo/config.toml` of its workspace, and a variable in the shell overrides that:

```toml
[env]
FLUXOS_THREAD_STACK_KB = "1024"
```

A thread that overflows its stack ends the VM. Memory that a thread does not touch costs
nothing, but all stacks have to fit in a quarter of the VM's memory, so larger stacks
mean fewer threads.

Free thread stacks sit in per-vCPU caches, and there are few of them. A vCPU puts
its cached stacks where the others can take them (`share_cached_stacks`) before it
shows as parked or yielded. A running one does so in its scheduler loop after
another vCPU's spawn found none (`STACK_REQUESTS`). That spawn yields and retries
for up to 1 ms before it fails.

A vCPU can start long after boot, when the application has used up the stacks and
the heap. `src/vcpu_memory.rs` sets aside its scheduler stacks and `PerVcpu` block
at boot. Starting a vCPU must not allocate anything.

The stack region runs from the aligned binary end to `stack_pd_boundary`. The
scheduler stacks of all configured vCPUs come first and thread stacks get the rest.
Heap allocation ends at the dynamic `BootInfo.net_region_base`. Preserve stack guards.
The allocator layers are per-vCPU magazines, slab classes, and the page pool;
feature selection lives in `Cargo.toml`.

`src/mem.rs` has the `memcpy`, `memmove` and `memset` of every guest, also for C code.
They may use SSE registers in every guest, and AVX registers only after the check of
`avx::IS_ON`, because a forced preemption saves those and no others. For the same reason an
interrupt handler must not call any function before it has saved them. Time a change with
lengths from 0 to 64 KB and with addresses that are not aligned.

Consume stack-clean and host-initialized-network proof flags only during early
boot before app execution. Reentry still scrubs stacks and must not reread mutable
BootInfo as evidence. Args/env/blob are immutable boot configuration.

## The Rust standard library

The feature `std` adds what [the library](../fluxos-std/AGENTS.md) asks of FluxOS:
`src/std_support.rs` (all functions that it calls), `src/futex.rs` (waiting, for its
locks), `src/tls.rs` (thread-local variables) and `src/fs.rs` (files). Without the
feature none of it is in a guest, and that must stay so: put new code, fields of
`Thread` and parts of `fluxos.ld` for it behind the feature.

- The scheduler loop sets the FS base in the one place that resumes threads. Any other
  code that resumes a thread must do it too, or the thread uses the variables of the
  thread that ran before it.
- FluxOS code can run where no thread does, and must not use thread-local variables.
  All vCPUs start with the same spare block, only so that a panic there can be reported.
  After a vCPU has run a thread, a panic outside of threads uses that thread's variables.
- `main` returning, or `exit`, ends the VM like returning from `entry!(main)` does, after
  the functions that are registered to run then. The host gets the exit status.
- Of the code for `std`, only `src/fs.rs`, with the `File` from `src/file.rs`, and the text
  of one error in the library know that files come from attached directories. Keep it so:
  another filesystem is to take their place.
- All threads have stacks of one size (`FLUXOS_THREAD_STACK_KB`). The library refuses to
  start a thread that asks for more.

`hyperflux-vmm/tests/fluxos_std.rs` tests it with the guests in `../fluxos-std/guests`.

## AVX

The feature `avx2` turns AVX on for each vCPU (`src/avx.rs`) and makes a forced
preemption save its registers. It does not need `std`. Nothing may use AVX before
`avx::enable`. Save the registers with `xsave64`, not `xsaveopt64`, which relies on what
this vCPU loaded last: threads move between vCPUs. Without the feature, a guest must
contain none of this except the message for invalid instructions.

## Networking and metrics

Read [Packet runtime contracts](docs/packet-runtime.md) when changing TCP progress,
lane ownership, retained-buffer lifetimes, or voluntary idle behavior. Packet
softirq workers are the benchmark path. Packet runtime work must not create fake
application runqueue pressure; future TCP deadlines can allow voluntary yield.

Queue-delay metrics are guest-owned and published by the scheduler in nanoseconds.
Guest timing probes retain raw guest TSC for later host normalization. ABI field
ownership and version rules live in [common](../hyperflux-common/AGENTS.md).

Use `just test fluxos` from the root. It runs this crate's unit tests on the host
(`just test fluxos-unit`), then guest behavior coverage through VMM tests, which need
`rustup component add rust-src` for the guests that use the standard library. Plain
`cargo test` does not run the unit tests, because the crate sets `test = false`.
The host workspace build invokes the guest build through the VMM build script.
