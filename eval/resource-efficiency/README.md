# ServerlessBench-inspired resource efficiency

This experiment uses a custom HP workload called Fetch-and-Fanout. It asks
whether HyperFlux can give LP useful capacity while one HP invocation waits for
TCP, then restore parallel execution without extending HP completion latency.
It compares allocation configurations within HyperFlux.
It does not isolate every component of core movement or establish broad
serverless compatibility.

The inspiration is [ServerlessBench's together.py](https://github.com/SJTU-IPADS/ServerlessBench/blob/master/Testcase1-Resource-efficiency/code/together.py).
That program fetches S3 configuration and distributes arithmetic across Python
processes. Fetch-and-Fanout instead uses a controlled TCP responder, eight movable
FluxOS guest threads, and deterministic integer recurrence work. It is not an unchanged
execution of ServerlessBench. The single persistent connection and one outstanding
invocation deliberately expose phase transitions; this is not a production
traffic model.

## Build and run

Run from the repository root. All dependencies must already be installed. The
runner selects kFlux by default and refuses to fall back to affinity. It loads
the production kFlux module after taking `/tmp/hyperflux-eval.lock` when needed,
starts Fluxion with root privileges for the module's production capability
checks, and unloads only the module it loaded. It leaves the host's network
configuration unchanged.

```sh
flock /tmp/hyperflux-eval.lock just build-host
flock /tmp/hyperflux-eval.lock eval/resource-efficiency/build.sh
flock /tmp/hyperflux-eval.lock cargo build --offline --release --manifest-path eval/resource-efficiency/clock/Cargo.toml
python3 eval/resource-efficiency/run.py --config dynamic --kernel-trace
```

The runner prints a new local directory under `/tmp/hyperflux-resource-efficiency/YYYY-MM-DD/`.
It rejects live output on NFS or a synchronous mount. After collection and
analysis, copy a completed run with `archive.py SOURCE NEW_NFS_DESTINATION`;
the script refuses an existing destination and SHA-256 verifies every copied
file. Keep the local source until verification succeeds.
It uses `/tmp/hyperflux-eval.lock`, shared with the policy-transient experiment.
A held lock or existing Fluxion process prevents a new run. Use that same lock
around builds and KVM tests when another task is active. The runner copies binaries
into each run root before executing them so concurrent rebuilds cannot replace
those binaries. It destroys only its own daemon process group and private socket.
Raw failed trials remain in place.

### Two-host testbed

`--testbed NAME` (default `$HF_TESTBED`, else `same-host`) runs the peer on a
separate client host. Fluxion then drives the profile's mlx5 port with DPDK,
and the peer becomes `peer-host`, a native program on the client with the
guest peer's exchange, checks and output format. HP and LP and their binaries are
unchanged; the peer VM and its core 10 are not used. A profile with
`TESTBED_SERVER_CPUS` renumbers the server CPUs below
([testbeds](../common/testbeds/README.md#server-cpu-numbering)); each trial
records the CPUs it used in `scenario.json` (`cores`), and `analyze.py` and
`trace.py` check placement against them. `peer-host`
maps its stamps into the server's TSC domain through `tsc-sync` probes taken
before and after each trial. It records the map and its error bound in
`peer-clock.json`, and `analyze.py` allows that bound when ordering peer
stamps against HP stamps. Build `peer-host` and `tsc-sync`, and a Fluxion with
the PCI backend, then prepare both hosts as described in
[eval/common/testbeds](../common/testbeds/README.md):

```sh
just build-fluxion-dpdk-mlx5
cargo build --release --manifest-path eval/common/tsc-sync/Cargo.toml
cargo build --release --manifest-path eval/resource-efficiency/peer-host/Cargo.toml
python3 eval/resource-efficiency/run.py --testbed chameleon --config dynamic
```

Two-host results answer the same question with a different load-generator
placement; keep them separate from the same-host results below.

### Full sweep

The manifests in [`manifests/`](manifests) fix every trial, its order and its
duration:

| Manifest | Trials | Purpose |
| --- | ---: | --- |
| `kflux-full-duration-pilot.json` | 3 | Full-length check before the sweep |
| `kflux-primary.json` | 54 | Primary measurements |
| `kflux-guarded.json` | 24 | Physical execution traces and marker overhead |

On a host with the documented CPU topology, existing KVM/perf/Rust/Python
prerequisites, and authorized passwordless `sudo`, build under the shared lock.
Clean kFlux's build directory so a prior `TEST_MODE=1` build cannot survive. The
runner also refuses a TEST_MODE module file or loaded module
(`scripts/kflux-require-production.sh`):

```sh
flock /tmp/hyperflux-eval.lock just build-host
flock /tmp/hyperflux-eval.lock eval/resource-efficiency/build.sh
flock /tmp/hyperflux-eval.lock cargo build --offline --release --manifest-path eval/resource-efficiency/clock/Cargo.toml
flock /tmp/hyperflux-eval.lock bash -c 'make -C hyperflux/kflux clean && just build-kflux'
flock /tmp/hyperflux-eval.lock eval/resource-efficiency/build.sh --features guarded-markers --target-dir target/guarded
```

The guarded build uses a separate target directory. The ordinary guest binaries
remain in `eval/resource-efficiency/guest/target/x86_64-unknown-none/release/`.
Choose a fresh local output root and run the full-duration pilot before the
54-trial sweep:

```sh
set -e
RUN_BASE=/tmp/hyperflux-resource-efficiency/manual-$(date -u +%Y%m%dT%H%M%SZ)
python3 eval/resource-efficiency/run.py --mode sweep \
  --manifest eval/resource-efficiency/manifests/kflux-full-duration-pilot.json \
  --out "$RUN_BASE/pilot"
python3 eval/resource-efficiency/analyze.py "$RUN_BASE/pilot"
python3 eval/resource-efficiency/validate.py "$RUN_BASE/pilot"
python3 eval/resource-efficiency/run.py --mode sweep \
  --manifest eval/resource-efficiency/manifests/kflux-primary.json \
  --out "$RUN_BASE/final"
python3 eval/resource-efficiency/analyze.py "$RUN_BASE/final"
python3 eval/resource-efficiency/validate.py "$RUN_BASE/final"
python3 eval/resource-efficiency/run.py --mode sweep \
  --manifest eval/resource-efficiency/manifests/kflux-guarded.json \
  --guest-binaries eval/resource-efficiency/guest/target/guarded/x86_64-unknown-none/release \
  --out "$RUN_BASE/guarded"
python3 eval/resource-efficiency/analyze.py "$RUN_BASE/guarded"
python3 eval/resource-efficiency/validate.py "$RUN_BASE/guarded" --calibration
python3 eval/resource-efficiency/diagnostics.py "$RUN_BASE/final" \
  --calibration "$RUN_BASE/guarded" --history "$RUN_BASE"
python3 eval/resource-efficiency/summarize.py "$RUN_BASE/final" --calibration "$RUN_BASE/guarded"
# Figures; needs a Python with matplotlib. Pick any trial that has a trace.
python3 eval/resource-efficiency/plot.py "$RUN_BASE/final" \
  --trace "$RUN_BASE/guarded/0011-dynamic/correlated-trace.json"
```

Stop if the pilot validation is not accepted or its physical traces do not
confirm all three core configurations. Do not replace failed trials silently.
Inspect each run's `outcome.json` and the generated `validation.json`; an
invocation count or process exit alone does not establish an accepted result.

### Calibrating for another host

Calibrate all cells, check outputs and execution traces, then freeze the final
matrix before collecting it:

```sh
python3 eval/resource-efficiency/calibrate.py --out /tmp/resource-calibration.json
python3 eval/resource-efficiency/run.py --mode sweep --manifest /tmp/resource-calibration.json
python3 eval/resource-efficiency/analyze.py RESULTS
python3 eval/resource-efficiency/validate.py RESULTS --calibration
python3 eval/resource-efficiency/calibrate.py --pilot RESULTS --out /tmp/resource-final.json
python3 eval/resource-efficiency/run.py --mode sweep --manifest /tmp/resource-final.json
python3 eval/resource-efficiency/analyze.py FINAL_RESULTS
python3 eval/resource-efficiency/validate.py FINAL_RESULTS
python3 eval/resource-efficiency/diagnostics.py FINAL_RESULTS --calibration RESULTS --history RUNS_DIRECTORY
python3 eval/resource-efficiency/summarize.py FINAL_RESULTS --calibration RESULTS
python3 eval/resource-efficiency/plot.py FINAL_RESULTS --trace PILOT_TRIAL/correlated-trace.json
```

`RESULTS`, `FINAL_RESULTS`, and `PILOT_TRIAL` are the paths printed by the runner.
Only request `trace.py` for a trial whose manifest enables `kernel_trace`. The
generator refuses to overwrite manifests, and the runner refuses to reuse a
result directory.

## Host and allocation semantics

Exact kernel, topology, commit, dirty state, policy settings, binary hashes, and
source snapshot are captured per run, with the kFlux module hash and the verified
local mount.

The CPU numbers below assume a 32-core/64-thread host where CPU *n*+32 is the SMT
sibling of CPU *n*, and no `TESTBED_SERVER_CPUS`. Eight physical workload cores
are logical CPUs 2–9. Their siblings, 34–41, are not assigned experiment work. Control, dataplane,
responder/driver, and Python orchestration use 0, 1, 10, and 12 respectively. The responder and driver run in one helper VM on core 10
using Fluxion's established same-host Packet path. They share the host dataplane
with the workload VMs, which is an unavoidable comparison limitation here.
No external NIC, S3, or Internet is involved.

| Configuration | HP allowed physical cores | LP allowed physical cores |
| --- | --- | --- |
| Dynamic | 2–9 | 2–9 |
| Fixed 2:6 | 2–3 | 4–9 |
| Fixed 8:0 | 2–9 | none during measurement |

Both workload VMs always have eight configured vCPUs. HP always uses eight
workers and the same inputs, code, and total recurrence iterations at a given
sweep point. All configurations use `spinning_vcpus=0`. Placement constraints
prevent lending across fixed partitions, including while HP blocks for TCP.
Idle HP cores remain unavailable to LP. A fixed partition is a capacity ceiling,
not a requirement that an idle vCPU spin.

The opt-in host environment variable `HF_EXPERIMENT_EMPTY_CORE_SET=1` lets
`set_core_set` accept `none`. It reuses normal forced parking and placement
constraints; it does not alter guest scheduling or Packet networking. The runner
prewarms LP, applies the empty set for 8:0, and restores placement only after HP
measurement finishes to drain LP records. Samples and KVM traces must confirm
zero LP execution in the measurement window. Configuration values alone are not
proof. The 8:0 case is HP peak reservation; zero LP service is intentional.

LP runs the existing TPC-H Q1 kernel over the existing SF-0.1 dataset with eight
continuous, independent partition workers. The adapter consumes every aggregate
and records completed partitions. It does not claim that sampled vCPU activity
is useful work. No reliable partial-row counter exists in this adapter, so a
partition crossing a window boundary is counted at completion, not prorated.
The maximum boundary uncertainty is eight partitions. Dataset files remain
unchanged.

## Work and timing

HP receives an invocation trigger, sends an eight-byte configuration request,
and blocks awaiting a two-word response. The helper waits the requested duration
on its dedicated core, then replies with a fixed nonce. HP uses the movable
`spawn_closure` and join pattern from `eval/tpch/src/fluxos/q1_runtime.rs`.
Each worker runs a dependent integer recurrence with worker-specific input.
`black_box`, returned results, and driver checks prevent eliminating the work.
The loop count is fixed before final runs, never calibrated per configuration.

Timestamp definitions:

| Field | Endpoint |
| --- | --- |
| Driver start/end | Before sending the invocation trigger / after receiving its entire result |
| I/O start/end | HP before sending its configuration request / after receiving the entire response |
| Compute start/end | HP before the first spawn / after every worker join returns |
| Spawn before/after | Around each `spawn_closure`; actual runnable publication lies inside this interval |
| Worker start/end | First instruction in the worker closure / after consumed recurrence output |
| Responder start/end | Around the requested delay, excluding TCP request/reply transport |
| LP start/end | Around one consumed Q1 partition scan |
| KVM entry/exit | Kernel trace of actual guest entry/exit, including physical CPU and vCPU host TID |
| Allocation sample | Host control-state snapshot, collected about every 100 ms; it is not execution proof |

Guest markers retain raw TSC. The VMM reports the exact per-vCPU KVM offset:
`host_tsc = guest_tsc + tsc_offset`. The analyzer requires equal offsets across
vCPUs for endpoints lacking a final vCPU ID. It fails rather than mixing clocks
when this condition is false. Durations use the daemon's calibrated host TSC
frequency. The clock helper reuses `hyperflux-vmm::host_tsc` and brackets a host
TSC read with `CLOCK_MONOTONIC_RAW`. Before/after pairs map perf timestamps to
host TSC, expose bracket uncertainty, and must agree with calibration within
100 ppm. Worker markers near a KVM interval boundary remain unassigned.

Demand-to-additional-core delay uses the first worker's runnable-publication
interval and the first observed worker start on another physical core. It reports
lower and upper bounds, not an allocation-command timestamp. Missing additional
execution is censored, not a zero delay. `additional_vcpu_execution_bound_*` in
the metrics table is only a guest-vCPU bound; use `correlated-trace.json` for
physical-core evidence. KVM entry alone does not establish useful LP progress. LP recovery bounds use
the latest HP KVM exit on a core and the first subsequent mapped LP scan start
or completion. Actual release may occur after that HP exit, and useful LP work
may begin inside an existing scan before its next marker. These are conservative
bounds to confirmed work, not exact release-to-first-instruction delays.

The primary wall interval starts after three seconds of successful warmup traffic
and lasts the requested duration. Last invocations crossing its end remain in raw
data and completion counts identify them separately. LP uses the same normalized
fixed interval. Startup, connections, work validation setup, and record export
are outside primary measurements. Guest records are buffered; hot loops do not
print each event. Short kernel traces are separate pilot instrumentation.

## Sweep and statistics

Calibration uses 1,000, 10,000, and 100,000 iterations per worker and TCP waits of
100 and 1,000 us. These logarithmic work amounts include short payloads whose
spawn/join overhead can dominate. Report observed compute durations as well as
work counts; do not call total compute-phase duration logarithmic if overhead
prevents that. The calibration matrix also compares worker instrumentation on
and off. Configuration order is randomized with saved seed 20260922.

The final manifest includes three independent repetitions of every configuration,
work amount, and I/O delay. For each work/wait point, a fixed wall duration is chosen from the slowest
configuration’s pilot rate to target at least 15,000 completed invocations per
trial. That duration is identical across configurations and repetitions at the
same point; rates normalize LP work to the exact observation duration.
Every p99 requires at least 10,000 completed samples. Missing tails remain null.
The figures show median across repetitions with the observed repetition range;
three repetitions do not establish a precise confidence interval. Report all
attempts and errors alongside conditional-success metrics. No failure is silently
replaced with a successful retry.

Before treating data as final, check completed-cell coverage, correctness, no
placement violations, trace loss, clock agreement, worker instrumentation cost,
requested versus observed durations, sufficient per-run p99 samples, and absence
of competing experiments or SMT sibling work.

### Raw record encoding

Recent runs use `PACKED_HP` and `PACKED_LP` headers followed by `DATA` lines.
These are lossless uint64 column deltas, signed zigzag, unsigned LEB128, then
base64. `codec.py` validates framing, varint width, and record count. The traced
HP schema has 68 columns: four driver/responder timestamps and the 64-word guest
reply. The untraced schema retains the four helper timestamps, eight HP header
words, and eight checked worker results, for 20 columns. LP has worker ID, start
TSC, end TSC, start vCPU, end vCPU, and row count. Four-byte serial writes reduce
post-measurement KVM exits. No compression or serial output runs in the measured
invocation loop.

### Instrumentation

Per-transfer file logging perturbs HP latency, so the primary sweep disables it
and guest worker tracing. Buffered primary phase timestamps, checked results, and 100 ms allocation
snapshots remain. Diagnostic physical execution traces use separate pilots.
Full-trial `Info.core_policy` counters remain available, but they include warmup
and drain and count grant decisions. They are not exact-window transfers or
execution proof. Missing exact-window transfer counts remain null, never zero.

### Memory and long-run validation

HP and the helper each receive the supported maximum of 1,024 MB; LP receives
256 MB. These sizes are identical across allocation configurations. FluxOS
recycles dead-thread stacks but deliberately retains descriptors to avoid ABA
hazards from stale wait-queue pointers, so a long trial of the shortest work cell
exhausts a 256 MB HP guest.

### Observation intervals

`kflux-primary.json` uses three repetitions, seed 20260922, and these fixed
intervals for **every** allocation configuration at each point:

| Iterations per worker | Requested wait, us | Observation, s |
| ---: | ---: | ---: |
| 1,000 | 100 | 10 |
| 1,000 | 1,000 | 20 |
| 10,000 | 100 | 10 |
| 10,000 | 1,000 | 20 |
| 100,000 | 100 | 35 |
| 100,000 | 1,000 | 45 |

### Guarded diagnostic markers

The `guarded-markers` feature uses the existing FluxOS preemption guard only
around each diagnostic TSC/vCPU-ID pair. This prevents guest migration between
those two reads. It does not hold the guard across work, networking, or joins.
Primary binaries are built without it; their phase durations use equal per-vCPU
TSC offsets and do not require a physical vCPU-ID pair. The guarded diagnostic
build is separate, as in [Full sweep](#full-sweep).

The six non-kernel-traced instrumentation trials compare worker markers off
against paired HP and LP markers on. Trace-off LP still records its normal scan
markers. LP scan markers confirm application execution associated with completed
useful scans; they do not identify the first arithmetic instruction after a
transfer.
