# vm-startup benchmark

Measures VM startup latency: the time from `boot_internal` entry on the host
to the first guest scheduler tick, as reported by the `startup_latency_probe`
guest binary.

## What it measures

The probe binary is a minimal bare-metal ELF that:

1. Reads the host-side `boot_tsc` timestamp from the `BootInfo` page (written
   by the VMM at `BOOT_INFO_ADDR + 8` just before spawning vCPU threads).
2. Captures the current TSC after the guest scheduler has initialized.
3. Computes the delta and prints `STARTUP_LATENCY_NS=<value>` to the serial
   console.
4. Writes the raw cycle delta back to `BootInfo` at offset 16 for programmatic
   host-side collection.
5. Executes `hlt` to terminate.

The measurement span includes: ELF loading, vCPU register setup, thread
spawning, barrier synchronization, kFlux core pinning, KVM_RUN entry, BSS
clearing, page allocator init, and scheduler init.

## Running

The script is **self-contained** — it builds all binaries, loads the kflux
kernel module, starts the fluxion daemon, runs the benchmark, and cleans up
on exit.

```bash
# Default: 100 iterations, 5 warmup, 1 vCPU, 32 MB
./bench/vm-startup/run.sh

# Custom configuration
ITERATIONS=200 WARMUP=10 MEMORY_MB=64 ./bench/vm-startup/run.sh

# Skip build (use pre-built binaries)
SKIP_BUILD=1 ./bench/vm-startup/run.sh

# Skip setup (kflux and fluxion already running)
SKIP_SETUP=1 ./bench/vm-startup/run.sh
```

> **Note:** Loading kflux and starting fluxion require `sudo`. The script will
> prompt for your password if needed.

## Output

```
[vm-startup] === Phase 1: Building binaries ===
[bench] building fluxion...
[bench] building hf-ctl...
[bench] building guest binary startup_latency_probe...
[vm-startup] === Phase 2: Setting up kflux and fluxion ===
[bench] loading kflux kernel module (requires sudo)...
[bench] starting fluxion daemon (requires sudo)...
[vm-startup] === Phase 3: Running benchmark ===
[vm-startup] TSC frequency: 3800000 kHz
[vm-startup] iterations=100 warmup=5 vcpus=1 memory_mb=32
[vm-startup] warmup 1/5: 41230 ns (discarded)
...
[vm-startup] iter 6/100: 39870 ns
...
[vm-startup] === Results (n=95, errors=0) ===
[vm-startup] min=38100 max=52400 mean=40300 p50=39900 p99=51200 n=95
[vm-startup] all values in nanoseconds
```

Raw per-iteration values are saved to `results/vm-startup/<timestamp>/raw_ns.txt`
when the `results/` directory exists at the repo root.

## Interpreting results

| Metric | Meaning |
|---|---|
| `min` | Best-case path (warm caches, no scheduling jitter) |
| `p50` | Typical latency under normal conditions |
| `p99` | Tail latency — watch this for SLA analysis |
| `max` | Worst case; may reflect OS scheduling noise or page faults |

A regression is typically visible as a sustained rise in `p50` or `p99` across
builds. Comparing `min` values across kernel versions isolates the critical path.

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `ITERATIONS` | `100` | Total boot iterations (including warmup) |
| `WARMUP` | `5` | Iterations discarded from statistics |
| `VCPUS` | `1` | Number of vCPUs per VM |
| `MEMORY_MB` | `32` | Guest memory in MB |
| `SKIP_BUILD` | `0` | Set to `1` to skip building binaries |
| `SKIP_SETUP` | `0` | Set to `1` to skip kflux/fluxion setup (assumes already running) |
| `HF_CTL` | auto-detected | Path to the hf-ctl binary |
| `FLUXION_SOCKET` | `/var/run/fluxion.sock` | Fluxion daemon socket path |
