# HyperFlux cross-VM core transfer

This benchmark alternates one physical core between two prepared single-vCPU
VMs through HyperFlux's existing `core_transfer` actuation path. Each transfer
starts with a running donor and a recipient parked with ParkAck. It measures
from the dataplane's transfer-request start through observation of fresh
**recipient application progress**, rather than stopping at host activation.
It uses ordinary HyperFlux vCPU threads and KVM_RUN. No other backend or API is
involved.

## Running

On a prepared kFlux host:

```bash
WORKLOAD=non-yielding just bench-core-transfer-hyperflux
WORKLOAD=yielding just bench-core-transfer-hyperflux
```

The default is `WORKLOAD=non-yielding ACTUATION_BACKEND=kflux`. Each invocation
gets a separate output directory. The two workloads are never pooled.
`ACTUATION_BACKEND=affinity` explicitly selects upstream's affinity fallback
for a software diagnostic; it cannot silently replace kFlux. The response's
actual backend must match the requested backend.

The launcher uses the repository's existing build, setup and cleanup helpers.
Loading kFlux changes host scheduling; use the documented prepared-host scope
in `hyperflux/kflux/AGENTS.md`. `SKIP_BUILD=1 SKIP_SETUP=1` uses an already-built
probe and a prepared daemon. The daemon must have no existing VMs and must
have its warm pool disabled. The client pauses allocation policy, boots and
parks each VM sequentially, then activates the first donor. Cleanup destroys
both VMs and restores the previous policy setting, including after failure.

Configuration:

| Variable | Default | Meaning |
| --- | --- | --- |
| `WORKLOAD` | `non-yielding` | `yielding` or `non-yielding` in both VMs |
| `ACTUATION_BACKEND` | `kflux` | Explicit HyperFlux actuation backend |
| `ITERATIONS` | `1000` | Measured transfer attempts, alternating directions |
| `WARMUP_ITERATIONS` | `100` | Separate warmup attempts |
| `TRANSFER_CORE` | First Fluxion VM core | Physical core retained across all transfers |
| `MEMORY_MB` | `64` | Memory per VM |
| `OUT_ROOT` | Timestamped `results/core-transfer/` directory | Must not contain previous result artifacts |
| `FLUXION_SOCKET` | Private socket under `OUT_ROOT` | Dedicated daemon control socket |
| `PROBE_BINARY` | Built `core_transfer_probe` | Exact instrumented guest ELF |
| `TIMEOUT_SECONDS` | `10` | Socket and boot-readiness timeout, not a latency threshold |

Use the normal `FLUXION_ALLOWED_CORES` launcher setting to constrain placement.
Host actuation retains its production timeouts. Donor readiness and recipient
application progress each have a separate 100 ms liveness deadline. Successful
long tails remain in the results; the deadline is not a latency target.
A timed-out transaction stops
the run; the client does not replace it with a faster successful attempt.

## Workloads and opt-in instrumentation

`core_transfer_probe` runs exactly one application thread. In non-yielding mode
it spins without voluntary scheduler calls, allocation or timed I/O. In yielding
mode it calls `yield_now()` once per loop. Both modes check a host request token
in the loop and publish an acknowledgement only when it changes. This is an
instrumented microbenchmark, not an uninstrumented application-speed claim.

The `core-transfer-probe` guest feature compiles two scheduler hooks: one just
before ParkAck, and one after asynchronous uThread context save with a pending
ParkRequest. Normal guest binaries omit both hooks. The versioned atomic block
occupies the reserved page at GPA `0x87000`, between BootInfo and metrics. It is
VM-private, single-vCPU telemetry and never authorizes ownership or replaces the
host's lifecycle checks.

Before each measurement, the host arms fresh, nonzero tokens for both VMs and
waits for the donor application to acknowledge its token. The recipient is
already ParkAck-parked, so it cannot acknowledge its new token until resumed.
The measured interval begins after this preparation, immediately before normal
transfer actuation. Token exhaustion, unready/mismatched guests, an active
recipient, or unpaused policy fail before actuation.

## Measurement contract: `cross-vm-app-progress-v1`

All timestamps come from fenced reads of the **same host dataplane TSC** and
use Fluxion's calibrated frequency. No guest clock conversion is involved.

| Field | Endpoint |
| --- | --- |
| `start_tsc` | Immediately before invoking normal transfer actuation |
| `host_activation_observed_tsc` | Actuation has returned and its host work has completed |
| `progress_observed_tsc` | Host observes the recipient application acknowledge this transfer's token |
| `elapsed_ns` | `start_tsc` through `progress_observed_tsc`, primary end-to-end metric |
| `host_activation_ns` | `start_tsc` through `host_activation_observed_tsc`, secondary host interval |

The progress endpoint is an **upper bound** on resumed application execution.
It includes the application's token-check cadence and the host's observation
lag, including any actuation bookkeeping completed before that observation.
It is not the first guest instruction, hardware interrupt delivery time, or
pure context-switch cost. Setup, donor-readiness wait and socket round trips
are excluded; raw socket round trips are retained separately.

Each response also contains VM/vCPU identities, the pCPU, both tokens, backend,
workload, raw timestamps and frequency. The client checks all identities,
monotonic tokens, timestamp order and exact integer duration recomputation.

Every attempt is retained and classified:

- `forced-preempt`: fresh donor ParkAck and a matching asynchronous-save token
  recorded while ParkRequest was pending.
- `cooperative-boundary`: fresh donor ParkAck without that asynchronous-save
  proof. Eligible for yielding summaries only.
- `no-fresh-park`: transfer completed without a new matching ParkAck token.
  Excluded from both summaries.

Non-yielding latency summaries include only `forced-preempt` attempts.
Yielding summaries accept either fresh-park path and retain their path counts.
Exclusions are reported, never silently retried or replaced. A run with zero
eligible measured samples fails. An error or missing recipient progress after
actuation stops collection and drains both VMs; measurement failure does not
pretend the transfer was rolled back.

## Artifacts and validation

`run.env` records source commit, selected host binary hash and guest feature.
`run.json` records the actual guest ELF hash, host/kernel, daemon configuration,
workload, backend, selected core, counts, completion status and cleanup errors.
It also obtains the connected daemon's PID from `SO_PEERCRED` and hashes
`/proc/<pid>/exe`, so reusing a daemon cannot silently attribute results to a
different local binary. `PROBE_BINARY` and `SKIP_SETUP` users must keep supplied
binaries matched to their source records; `checkout_commit` identifies the
launcher checkout, not an asserted build commit for an external daemon.

`samples.jsonl` retains each warmup/measured command and full response before
validation. `summary.json` appears only after successful validation and cleanup.
It includes the attempted and eligible populations, path/exclusion counts and
mean/min/max/p50/p90/p99/p999 for eligible end-to-end and host intervals. Small
smoke tests establish correctness; their tail percentiles are not qualification.

```bash
just test-core-realloc-harness
cd hyperflux
cargo test -p hyperflux-common transfer_probe -- --test-threads=1
cargo test -p fluxion --features testing --test cross_vm_benchmark -- --test-threads=1
```

The last test starts a real affinity-backed Fluxion daemon, invokes the real
Python client, and runs both guest modes with repeated alternating transfers.
It requires four available CPUs and KVM access. It checks software behavior,
not physical kFlux latency. Physical claims require a separate prepared-host
kFlux run with exact host/module/binary identities and retained raw artifacts.
