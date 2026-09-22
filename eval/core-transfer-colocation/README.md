# Core-transfer latency under colocation

Measures how long HyperFlux takes to move a core from a busy best-effort VM
(x264) to a latency-critical VM (memcached) while both run. It uses production
kFlux and Packet networking over a local veth pair, with the normal allocation
policy active.

Three latencies are reported for each transfer:

| Endpoint | Measures |
| --- | --- |
| Recipient runtime resume | Transfer start until FluxOS runs on the new core |
| Host actuation | Transfer start until the host completes its side |
| Host observation | Transfer start until the host sees the resume marker; an upper bound |

Runtime resume is the main result. It shows that the guest runtime is executing,
not that the application has made progress. See
[runtime-transfer telemetry](../../docs/reference/runtime-transfer-telemetry.md)
for the clocks and markers.

## Placement

The scripts assume 32 physical cores and 64 logical CPUs, with NUMA node 0 on
`0-15,32-47` and node 1 on `16-31,48-63`. Check `lscpu -e` first; on another
topology, edit the lists in `bench/mini-colocation/core-transfer.sh` and the
`perf-prep.sh` arguments below.

| Use | CPUs |
| --- | --- |
| Control, dataplane, network | 0, 1, 2 |
| VMs | 3-10 |
| Load drivers | 16-31,48-63 |

SMT siblings of the VM CPUs run no experiment work. Both VMs have 8 vCPUs.
Memcached is guaranteed 4 cores and x264 none.

## Build and run

From the repository root, with passwordless `sudo`, on a host that runs nothing
else:

```bash
# Use a new absolute output directory for every campaign.
out=/tmp/hf-core-transfer-$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$out"
bash bench/mini-colocation/build-core-transfer.sh > "$out/build.log" 2>&1
python3 bench/mini-colocation/capture-core-transfer-host.py "$out/before"

# Tune the host: fixed frequency, turbo off, IRQs on node 1, noisy services stopped.
state=/run/hf-core-transfer-$(date -u +%Y%m%dT%H%M%SZ)
sudo env SKIP_BUILD=1 PERFPREP_STATE_DIR="$state" PERFPREP_RESULTS_DIR="$out/preparation" \
  scripts/perf-prep.sh prepare --cores 0-15,32-47 \
  --housekeeping-cores 16-31,48-63 --stop-services --yes > "$out/prepare.log" 2>&1
python3 bench/mini-colocation/capture-core-transfer-host.py "$out/prepared"

RATES=65000 REPETITIONS=3 MEASURE_S=30 \
  bench/mini-colocation/core-transfer.sh "$out/measurement" > "$out/measurement-driver.log" 2>&1
python3 bench/mini-colocation/capture-core-transfer-host.py "$out/after"
python3 bench/mini-colocation/analyze-core-transfers.py "$out/measurement"

# Undo the host tuning.
sudo env PERFPREP_STATE_DIR="$state" scripts/perf-prep.sh restore
```

`SKIP_BUILD=1` reuses the RDTSC probe that the build script already built; the
probe still runs. `core-transfer.sh` records its settings in `run.env` and stops
at the first failed repetition. Each repetition removes its veth pair and unloads
the kFlux module it loaded.

## Workload

Each repetition is 10 s at 10K requests/s, 10 s idle, 30 s measured at
65K requests/s, and 10 s cooldown. Memcached uses YCSB-B, 100,000 keys, 256-byte
values, 64 connections, pipeline window 1, seed 1 and a 64 MiB cache. x264 runs
throughout with 4 closed-loop connections, 8 workers, 352x288 frames, 8 frames per
request, QP 26, search range 16 and seed 1.

## Analysis

The analyzer writes `core-transfer-summary.json` and `core-transfer-attempts.csv`.

- It selects transfers that start inside the measured window of
  `raw/phase_windows.json`, and excludes an endpoint that falls outside it.
- p50 and p99 use nearest rank over the samples of all repetitions. No outliers
  are trimmed.
- The CSV keeps every attempt with its outcome. Report failures and exclusions
  beside the latency of successful transfers.
- Telemetry is on throughout, and its cost is not subtracted.

`--output-dir` writes the analysis elsewhere. To test the analysis code without
KVM or kFlux:

```bash
python3 -m unittest discover -s bench/mini-colocation/tests -v
python3 -m unittest discover -s eval/scenarios/scripts -p test_runtime_transfers.py -v
```
