# FluxOS contention microbenchmark

Measures the FluxOS paths that every vCPU of one guest uses at the same time:
the allocator's tcache depot and slab classes, thread spawn and join on the
scheduler run queues, and cross-vCPU wakeups. Use it to see whether a change to
shared FluxOS state, such as cache-line padding, changes the cost of these
paths as the vCPU count grows. Application benchmarks dilute such effects; this
one isolates them.

The guest is
[`contention_probe`](../../hyperflux/hyperflux-guest-apps/examples/contention_probe.rs),
which documents its phases. It runs under
[`bench_elf_runner`](../../hyperflux/hyperflux-vmm/examples/bench_elf_runner.rs)
with no Fluxion and no kFlux. Each vCPU is activated and polls for work when
idle (`--spinning-vcpus` equal to the vCPU count), so nothing parks during a
run, and `taskset` confines the runner to one host core per vCPU. The threads
are not pinned one to a core, but with every vCPU busy they rarely move.

## Run

Needs `/dev/kvm` and idle host cores. Measure only on an exclusive machine.

```bash
bench/fluxos-contention/run.sh --cores 2,4,6,8,10,12,14,16,18,20,22,24,26,28,30,32
```

`--cores` lists the host cores; a run with N vCPUs uses the first N. Keep them
on one NUMA node and away from core 0. `--vcpus` (default `2,4,8,16`),
`--reps` (default 5) and `--out` adjust the sweep. Each run is limited to 300
seconds.

## Output

- `raw/vcpus-<N>-rep-<R>.log`: the runner and guest output.
- `summary.tsv`: one row per run and phase, with `placed`, `ops`, `cycles` and
  `cycles_per_op`. A run whose allocation or spawn failed has no rows.

`cycles_per_op` is the TSC span from the first worker's start to the last
worker's end, times the worker count, divided by the operations completed: the
average cost of one operation on one vCPU. A row is valid only if `placed`
equals `vcpus`.

To compare two trees, build and run each from its own checkout and interleave
their runs, so drift in the host affects both alike.
