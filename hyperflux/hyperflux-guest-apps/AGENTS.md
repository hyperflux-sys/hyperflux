# hyperflux-guest-apps

Example guest applications running on FluxOS LibOS.

## Purpose

Contains standalone `no_std` guest binaries that link against the FluxOS library crate (`hyperflux-fluxos`) to demonstrate and test LibOS functionality. Each example is compiled as an ELF binary loaded into a VM by the VMM's ELF loader.

The guest-app tree now has two lanes:
- Stable app/workload examples should use the public `thread`, `sync`, `time`, `net`, and `hint` surfaces.
- Probe / benchmark / allocator-sensitive examples may use `fluxos::experimental`.

`net_bench_client` and `net_bench_server` keep RTT payload buffers capped at
16 KiB on-stack, but throughput chunks are heap-backed and may be configured up
to 128 KiB with `HF_NET_BENCH_CHUNK_SIZE` / `--chunk-size`. This lets same-host
Packet runs exercise full TCP window-budget sends without changing TCP window
or inflight constants.

## Structure

```
hyperflux-guest-apps/
├── Cargo.toml              # Declares examples, depends on hyperflux-fluxos
├── .cargo/config.toml      # Targets x86_64-unknown-none, links with link.ld
├── link.ld                 # Linker script: code at 0x200000 (GUEST_CODE_START), BSS symbols
├── src/lib.rs              # Minimal lib (placeholder for shared utilities)
└── examples/
    ├── heap/               # Heap allocator tests (10 examples)
    ├── print_exit.rs       # Spawn + join single thread
    ├── counter.rs          # 4 threads, AtomicU32 increment to 40
    ├── simple_boot.rs      # FluxOS boot test (single vCPU)
    ├── blocked_idle_probe.rs # Scheduler blocked-idle explicit-yield/spin-floor probe
    ├── simple_halt.rs      # VMM infrastructure test (raw _start)
    ├── api/                 # FluxOS API contract fixtures
    │   ├── thread_advisory.rs # Stable thread/runtime/advisory coverage
    │   ├── runtime_capacity.rs # Stable live-capacity reporting / wait coverage
    │   ├── runtime_config.rs   # Stable boot config / args/env/blob coverage
    │   ├── cancellation.rs     # Stable cancellation / shutdown / join coverage
    │   ├── time_plus_interval.rs # Stable deadline / ticker / monotonic time coverage
    │   ├── blocking_time.rs   # park/unpark + timeout/sleep coverage
    │   ├── sync.rs            # WaitQueue / sync / coordination coverage
    │   ├── channels.rs        # mpsc / oneshot coverage
    │   ├── net_client.rs      # Typed client-side networking coverage
    │   └── net_listener.rs    # Guest-listener networking coverage
    ├── packet_wait_pressure_*.rs # Packet readiness-wait pressure probes
    ├── net_bench_*.rs      # Packet performance harness peers configured through boot env
    ├── many_threads.rs     # 40 threads in batches of 8
    ├── stack_guard.rs      # Stack overflow protection test
    ├── closure_spawn.rs    # Closure-based thread spawning
    ├── runtime_capacity_change_probe.rs # Interactive live-capacity change probe
    ├── pinned_task_probe.rs # Hard-pinned thread behavior under parking
    ├── percpu_test.rs      # Multi-vCPU identification test
    └── work_stealing.rs    # Cross-vCPU work stealing demonstration
```

## Examples

| Example | Entry Style | Description |
|---------|-------------|-------------|
| `print_exit` | `entry!(main)` | Spawn one thread, join, exit |
| `counter` | `entry!(main)` | 4 threads increment AtomicU32 to 40 |
| `many_threads` | `entry!(main)` | 40 threads in batches of 8, counter to 320 |
| `stack_guard` | `entry!(main)` | Deep recursion to trigger guard page fault |
| `closure_spawn` | `entry!(main)` | Closure-based spawn with value capture |
| `notify_coordination` | `entry!(main)` | Notify-based blocked-thread coordination smoke |
| `condvar_coordination` | `entry!(main)` | `Mutex` + `Condvar` coordination smoke |
| `api_thread_advisory` | `entry!(main)` | Stable thread/runtime/advisory smoke for movable vs pinned spawn, cross-queue FIFO ordering, configured/max vCPU reporting, capacity snapshot, scoped advisory restore, and `hint::spin_loop()` |
| `api_blocking_time` | `entry!(main)` | `park`, explicit `UnparkHandle`, `park_timeout`, `sleep`, `sleep_until`, and `Instant` lower-bound timing checks |
| `api_sync` | `entry!(main)` | `WaitQueue`, timeout variants, `Barrier`, `Semaphore`, and `Once` contract coverage |
| `api_channels` | `entry!(main)` | `mpsc` close/full/timeout behavior plus `oneshot` close, timeout, and retry-friendly receive cases |
| `api_runtime_capacity` | `entry!(main)` | Stable timeout/no-change coverage for `wait_for_capacity_change()` plus configured/live snapshot reads |
| `api_runtime_config` | `entry!(main)` | Boot-time `args()`, `env()`, `env_var()`, and `config_blob()` coverage for empty and populated configs |
| `api_cancellation` | `entry!(main)` | `CancellationToken`, shutdown token, cancelable joins, cancelable sleeps, and cancelable channel waits |
| `api_time_plus_interval` | `entry!(main)` | `Deadline`, `Interval`, `ticker`, monotonic semantics, and cancelable ticker coverage |
| `runtime_capacity_change_probe` | `entry!(main)` | Interactive host-driven runtime-capacity change probe used by control-plane regressions |
| `api_net_client` | `entry!(main)` | `Ipv4Addr` / `SocketAddrV4`, `tcp_connect`, `connect_raw`, `try_send`, `try_recv`, `conn_id`, and explicit close |
| `api_net_listener` | `entry!(main)` | `TcpListener::bind`, `tcp_listen`, `try_accept`, `accept`, guest-server I/O, and explicit close |
| `pinned_task_probe` | `entry!(main)` | Probe binary for hard-pinned-thread locality, stranding, and wake-after-park behavior |
| `simple_boot` | `entry!(main)` | Minimal FluxOS boot test |
| `blocked_idle_probe` | `entry!(main)` | Probe for blocked-thread idle waits, explicit-yield, and spinning-vCPU veto behavior |
| `simple_halt` | raw `_start` | VMM infrastructure test (no FluxOS scheduler) |
| `percpu_test` | `entry!(main)` | Multi-vCPU identification |
| `work_stealing` | `entry!(main)` | Cross-vCPU work stealing |
| `heap/*` (10) | `entry!(main)` | Slab allocator validation: size classes, reuse, alignment, OOM, multi-vCPU stress, fragmentation, bootstrap, dealloc |
| `rdtsc_trap_probe` | raw `_start` | Pre-flight check that RDTSC/RDTSCP is not VMExit-trapped; used by check-rdtsc-exiting.sh |
| `uthread_spawn_probe_common` | N/A | Shared measurement library for uThread spawn latency probes (`joinable`/`detached`, `steady_hot` and `first_n`) |
| `uthread_spawn_probe` | `entry!(main)` | Env-configured probe binary for warmed steady-state spawn and zero-warmup first-N samples |

## Writing a New Example

```rust
#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

fn main() {
    let handle = spawn(worker).expect("spawn failed");
    handle.join();
    serial_println!("Done!");
}

fn worker() {
    serial_println!("Hello from worker!");
}
```

**Note**: Applications using `entry!` must NOT define their own `#[panic_handler]` or `_start`. For low-level tests needing manual boot control, use the raw `_start` pattern (see `simple_halt.rs` for reference).

**After creating the example:**
1. Add `[[example]]` entry in `Cargo.toml`
2. Add the example name to `GUEST_APPS_EXAMPLES` in `hyperflux-vmm/build.rs`
3. Add a corresponding integration test in `hyperflux-vmm/tests/fluxos_guest_apps.rs`, `tests/fluxos_api.rs`, `tests/fluxos_net.rs`, or another focused suite as appropriate

## FluxOS API Used

| API | Module | Description |
|-----|--------|-------------|
| `entry!(main)` | `hyperflux_fluxos` | Declarative entry point macro |
| `spawn(fn())` | `hyperflux_fluxos::thread` or crate root | Spawn movable thread from function pointer |
| `spawn_detached(fn())` | `hyperflux_fluxos::thread` or crate root | Spawn movable thread without a `JoinHandle` or `JoinState` |
| `spawn_closure(Box<dyn FnOnce()>)` | `hyperflux_fluxos::thread` or crate root | Spawn movable thread from closure |
| `spawn_pinned(fn())` | `hyperflux_fluxos::thread` or crate root | Spawn a hard-pinned thread bound to the current guest vCPU |
| `spawn_pinned_closure(Box<dyn FnOnce()>)` | `hyperflux_fluxos::thread` or crate root | Spawn a hard-pinned closure bound to the current guest vCPU |
| `yield_now()` | `hyperflux_fluxos::thread` or crate root | Cooperative fairness hint for runnable work |
| `yield_to_ready()` | `hyperflux_fluxos::thread` or crate root | Cooperative yield that runs already-ready local work before resuming the caller; default deferred-ready placement uses the normal run queue, and `HYPERFLUX_LOCAL_HANDOFF_QUEUE=1` restores the private same-vCPU handoff queue |
| `park()` / `park_timeout()` | `hyperflux_fluxos::thread` | Low-level blocked-thread power APIs |
| `JoinHandle::join()` | `hyperflux_fluxos::thread` | Block until thread completes |
| `current()` / `UnparkHandle::unpark()` | `hyperflux_fluxos::thread` | Current-thread inspection and explicit wake handles |
| `Mutex`, `Condvar`, `Notify` | `hyperflux_fluxos::sync` | Stable blocked coordination primitives |
| `WaitQueue`, `Barrier`, `Semaphore`, `Once` | `hyperflux_fluxos::sync` | Stable blocked coordination and one-time init primitives |
| `CancellationToken` | `hyperflux_fluxos::sync` | Guest-local cooperative cancellation and shutdown propagation |
| `mpsc`, `oneshot` | `hyperflux_fluxos::sync` | Guest-local channels with close/timeout/cancel-aware variants |
| `sleep`, `sleep_until`, `Instant`, `Deadline`, `Interval` | `hyperflux_fluxos::time` | Guest-local monotonic timing, deadlines, and ticker helpers |
| `tcp_connect`, `tcp_listen` | `hyperflux_fluxos::net` | Convenience wrappers for typed connect/listen |
| `serial_println!()` | `hyperflux_fluxos` | Print to serial port (0x3f8) |
| `TcpStream::connect()` | `hyperflux_fluxos::net` | Typed TCP connect via `SocketAddrV4` |
| `TcpListener::bind()` | `hyperflux_fluxos::net` | TCP listen via VMM |
| `fluxos::runtime::{configured_vcpus,max_vcpus,capacity,wait_for_capacity_change,args,env,env_var,config_blob,shutdown_token,signal_shutdown}` | `hyperflux_fluxos::fluxos::runtime` | Stable runtime-capacity, boot config, and cooperative shutdown surface |
| `fluxos::advisory::*` | `hyperflux_fluxos::fluxos::advisory` | Stable guest-local task-class and parallelism hints |
| `hint::spin_loop()` | `hyperflux_fluxos::hint` | Stable CPU spin hint |
| `current_vcpu_id()` | `hyperflux_fluxos::fluxos::experimental` | Experimental vCPU inspection for probes/tests |
| `MetricsWriter`, TSC helpers | `hyperflux_fluxos::fluxos::experimental` | Probe and benchmark instrumentation |

## Advisory TODO

`fluxos::advisory::{TaskClass, parallelism_hint}` is still metadata-only. Keep examples/tests honest about that until scheduler and host-policy work starts consuming these hints.

## Linker Script (link.ld)

- Code starts at `0x200000` (`GUEST_CODE_START` from `hyperflux-common`)
- Sections: `.text` (entry `_start` first), `.rodata`, `.data`, `.bss`
- Exports `__bss_start` / `__bss_end` symbols for BSS clearing
- Discards `.eh_frame`, `.note*`, `.comment*`
