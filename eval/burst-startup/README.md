# HyperFlux Burst Startup Harness

This harness measures the delay when many HyperFlux hello-world VMs are issued
at once. The default run launches a 5,000-VM client-side burst and plots the CDF
of each VM's issue-to-fully-started latency.

## Measurement Boundary

The default CDF uses `latency_ns`, defined as client monotonic time from the
common burst issue barrier to Fluxion `bench_metrics` reporting startup-complete
guest readiness for that VM. This includes control-plane fanout, scheduler
admission queuing, VM creation, boot arming, guest boot, metrics polling, and
any delay caused by overcommitting the available VM core set.

HyperFlux's internal canonical startup metric is still saved as
`internal_boot_latency_ns` in `samples.csv`. Use that column when you want the
isolated VMM/guest startup interval rather than the one-shot burst delay.

The default setup is tuned for the best current HyperFlux one-shot burst path:

- concurrent issue mode is enabled, with `--concurrency` defaulting to 100.
  All 5,000 requests share the same issue timestamp; the dispatcher width only
  limits how many control-socket start transactions are in flight at once.
- concurrent mode defaults to no serial warmup or pool-prime cycles, so the
  measured run is the burst itself.
- kFlux actuation is required by default.
- Fluxion warm-pool reuse is enabled.
- lazy memory is the default build path.
- `FLUXION_STARTUP_ADMISSION_PROFILE=1` is enabled so startup sub-phase metrics
  are present.
- Fluxion vCPU thread stacks default to 256 KiB for large bursts.
- Fluxion's cold kFlux waiter readiness timeout defaults to 10 seconds for the
  burst harness, because the production 1-second watchdog is too short while
  thousands of vCPU threads are being created.
- Per-VM issue-to-ready and control-command timeouts default to 120 seconds for
  the 5K burst.
- Fluxion is launched with `prlimit --nofile=1048576:1048576` by default so
  KVM can hold thousands of per-VM descriptors during a 5K burst.
- control, dataplane, and network reactor cores default to `0`, `1`, and `2`.
- VM vCPU placement defaults to cores `3-<75% mark>` when enough CPUs exist
  (`3-23` on this 32-CPU host).
- the driver defaults to the final quarter of the online CPU set when enough
  CPUs exist (`24-31` on this 32-CPU host).
- VM shape defaults to one vCPU, 32 MiB memory, no guaranteed core reservation,
  and no guest spin floor.

The zero guaranteed-core default is intentional for 5K one-shot startup: a
one-core guarantee would reject new VMs after the managed physical core budget
is exhausted, while zero guarantee lets all VMs enter the startup queue and
measures the resulting delay.

## Usage

```bash
# From the repository root.
eval/burst-startup/run.sh
```

Useful variants:

```bash
# Fast concurrent smoke
eval/burst-startup/run.sh --samples 20 --concurrency 20

# Reproduce the strict direct 5K client burst failure mode
eval/burst-startup/run.sh --samples 5000 --concurrency 5000

# Isolated serial warm-start microbenchmark shape
eval/burst-startup/run.sh \
  --mode serial \
  --samples 5000 \
  --guaranteed-cores 1 \
  --accept-startup-mode canonical-warm

# Reuse an already-running warm-pool Fluxion daemon
eval/burst-startup/run.sh --skip-setup --samples 5000

# Host-specific placement override
eval/burst-startup/run.sh \
  --service-cores 0,1,2 \
  --vm-cores 3-23 \
  --driver-cores 24-31
```

## Output

Each run writes a timestamped directory under `eval/burst-startup/results/`:

- `samples.csv`: one row per attempted VM start.
- `raw_metrics.jsonl`: raw `bench_metrics` JSON plus the corresponding CSV row
  for successful samples.
- `summary.csv`: aggregate issue-to-ready latency percentiles.
- `cdf.csv`: sorted per-VM latency and cumulative probability.
- `startup_latency_cdf.svg`: CDF plot.
- `manifest.json`: host facts, core setup, command configuration, and paths.
- `fluxion.log`: Fluxion stdout/stderr when the harness starts the daemon.

For the one-shot burst, inspect both `n` and `error_count` in `summary.csv`.
`noncanonical_count` is expected to be non-zero when the burst exceeds the
current warm-pool shell depth; those VMs still remain in the CDF unless
`--accept-startup-mode canonical-warm` is selected.
