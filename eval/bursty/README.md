# Bursty Memcached Core-Redistribution Experiment

This harness measures continuous Memcached latency while a colocated
best-effort VM runs in the background and Memcached offered load changes
abruptly inside one run. The default BE workload is x264; HyperFlux can also
run continuous TPC-H Q1 as BE with `--be tpch`.

```text
warmup 5K qps (unmeasured) -> [5K qps -> 30K qps -> 60K qps] x 4
```

The goal is to compare HyperFlux active-core redistribution against commodity
control mechanisms over the same 8-core VM allocation pool. By default, host
placement follows the colocation-sweep convention: baseline service/helper cores
`0,1,2`, Fluxion's own cores `0,1`, VM allocation cores `3-10`, and host workload/helper cores `11-63` (every CPU
after the VM cores that is not isolated or tickless). The VMM
baselines boot 8 vCPUs per VM, while their measured oracle core budget
redistributes as:

```text
warmup/5K phases: Memcached:x264 = 2:6
30K/60K phases:   Memcached:x264 = 6:2
```

## Cases

Default cases:

| Case | Mechanism | VM/network shape |
|---|---|---|
| `hyperflux-colocated` | HyperFlux kFlux allocation | HyperFlux-native Memcached+x264 by default, or Memcached+TPC-H with `--be tpch`; LC max 8/guarantee 4, BE max 8/guarantee 0; Fluxion chooses active cores from metrics |
| `fc-cgroup-colocated` | paired host cgroup v2 `cpu.max` changes | Two Firecracker VMs, each boot 8 vCPUs; LC quota 2/6, BE quota 6/2 |
| `ch-cgroup-vhost-colocated` | paired host cgroup v2 `cpu.max` changes | Two Cloud Hypervisor VMs, boot 8 vCPUs, 16 `vhost-user-net` queues; LC quota 2/6, BE quota 6/2; vhost backends on service cores |
| `ch-hotplug-vhost-colocated` | paired Cloud Hypervisor `/vm.resize` | Two Cloud Hypervisor VMs, boot 8 vCPUs with 16 queues; initial resize LC/BE to 2/6, high/peak resize to 6/2; vhost backends on service cores |
| `ch-cgroup-tap-colocated`, `ch-hotplug-tap-colocated` | as the two cases above | The same VMs with TAP and one queue pair, as in `eval/multi-runtime` |

`--be tpch` runs only `hyperflux-colocated`; the Firecracker and Cloud
Hypervisor cases support x264 only. The
TPC-H BE is the same in-guest `tpch_q1_continuous` workload used by the
colocation sweep.

Memcached-alone cases run only when named:
`hyperflux-elastic`, `fc-cgroup`, `ch-cgroup-vhost`, and `ch-hotplug-vhost`.

## Run

Generate a dry-run plan without booting VMs:

```bash
eval/bursty/run.sh --dry-run
```

Run the default matrix:

```bash
eval/bursty/run.sh
```

Run one case:

```bash
eval/bursty/run.sh --case ch-hotplug-vhost-colocated
```

Run Memcached with continuous TPC-H Q1 as the HyperFlux BE:

```bash
eval/bursty/run.sh --be tpch --bucket-ms 10
```

Run the HyperFlux Memcached+TPC-H row with the same clean-window shape used by
`eval/colocation-sweep`:

```bash
eval/bursty/run.sh \
  --be tpch \
  --tpch-mode partition_scan \
  --phase-model clean-window \
  --low-rate 10000 \
  --peak-rate 60000 \
  --measured-sec 30 \
  --prime-sec 10 \
  --drain-sec 10 \
  --cooldown-sec 10 \
  --bucket-ms 10
```

Useful knobs:

```bash
eval/bursty/run.sh \
  --be x264 \
  --low-rate 5000 \
  --high-rate 30000 \
  --peak-rate 60000 \
  --warmup-sec 5 \
  --phase-model bursty \
  --measured-sec 60 \
  --phase-sec 5 \
  --low-cores 2 \
  --high-cores 6 \
  --boot-vcpus 8 \
  --hf-max-vcpus 8 \
  --hf-lc-guaranteed-cores 4 \
  --hf-be-guaranteed-cores 0 \
  --bucket-ms 100 \
  --cgroup-period-us 1000 \
  --tpch-sf 0.1 \
  --tpch-dataset-dir eval/tpch/dataset/sf-0.1
```

Compare a shorter phase duration while keeping the measured window at 60s:

```bash
eval/bursty/run.sh --phase-sec 2 --out-root eval/bursty/results/<run-2s>
```

Cloud Hypervisor runs with both of its network modes, because vhost-user was the slower
one in `eval/multi-runtime`. The case name says which mode it uses.

## Outputs

Each run writes under `eval/bursty/results/<timestamp>/`:

| File | Contents |
|---|---|
| `run.env` | Matrix metadata and placement defaults |
| `phase-plan.json` | Rate phases, measured windows, phase model, and target core schedule |
| `rep-XX/<case>/lc-memcached/driver/raw/latency.csv` | Raw per-request latency stream from the shared Memcached driver for FC/CH colocated cases |
| `rep-XX/<case>/be-x264/driver/summary.json` | x264 best-effort throughput and latency summary for FC/CH colocated cases |
| `rep-XX/hyperflux-colocated/**/derived/phase-summary.json` | TPC-H continuous BE query samples and throughput for `--be tpch` |
| `rep-XX/<case>/actuation-events.jsonl` | cgroup quota or CH hotplug events, when applicable |
| `timeseries.csv` | Bucketed latency over time |
| `phase-summary.csv` | Per-measured-phase latency and goodput summary |
| `summary.csv` | Per-case aggregate summary |
| `figures/bursty_memcached_p99.{png,pdf}` | p99 latency time series |

Re-derive from an existing result root:

```bash
eval/bursty/run.sh --extract-only --out-root eval/bursty/results/<run>
```

## Fairness Contract

- Every case in one result root uses the same Memcached driver, keyspace, value
  size, cache size, connection count, pipeline window, seed, and selected
  phase model. The default phase model is the 5K warmup plus repeated measured
  5K/30K/60K burst shape.
- Firecracker and Cloud Hypervisor run stock memcached by default. Set
  `MEMCACHED_SERVER=ours` to run the [server of the HyperFlux
  guest](../../hyperflux/apps/memcached_hyperflux/README.md) there too. `run.env` records it.
- `--phase-model clean-window` switches the phase plan to the colocation-sweep
  shape: unmeasured prime, unmeasured drain, measured steady window, unmeasured
  cooldown. This is intended for diagnosis and sweep alignment, not for the
  default burst-transition comparison.
- Every case has an 8-core VM host-core envelope by default on cores `3-10`,
  with service/helper work on `0,1,2` and host workload/helper affinity `11-63`.
  For cgroup and
  Cloud Hypervisor hotplug, the default oracle phase budget is LC:BE `2:6`
  during 5K phases and `6:2` during 30K/60K phases. Warmup also uses LC:BE
  `2:6` but is excluded from plotted/derived measured rows.
- HyperFlux does not receive that phase-boundary oracle schedule. It boots the
  LC and BE VMs with `vcpus_max=8` each by default, LC `guaranteed_cores=4`,
  BE `guaranteed_cores=0`, and lets Fluxion reallocate active cores from the
  published runtime metrics.
- Firecracker and Cloud Hypervisor cgroup lanes boot 8-vCPU VMs and change only
  host CPU quota at the phase boundaries. With the default 1 ms period, warmup
  and 5K phases write LC `cpu.max = 2000 1000` and BE `cpu.max = 6000 1000`;
  30K and 60K phases write LC `cpu.max = 6000 1000` and BE `cpu.max = 2000 1000`.
- Cloud Hypervisor `vhost_user_net` backends are host-side service processes.
  The harness pins them to service cores `0,1,2` by default and does not place
  them in VM cgroups or resize them with CH hotplug.
- Cloud Hypervisor hotplug boots both VMs with `--cpus boot=8,max=8`, configures
  16 `vhost-user-net` queues, then applies initial `/vm.resize` calls before
  releasing either driver: LC to 2 vCPUs, BE to 6 vCPUs. Subsequent resize calls
  follow the repeated shared phase schedule: LC `2,6,6,...` and BE `6,2,2,...`
  after warmup.
- Load generators remain outside the VM-core envelope. Defaults use host cores
  `11-63` for Memcached, x264, and delegated host helper work, and cores
  `0,1,2` for VMM/service work when the delegated runner exposes those knobs.
  TPC-H continuous BE runs in-guest and has no separate host-side BE driver.
- The cgroup and hotplug baselines get a best-case phase-boundary oracle. This
  intentionally removes controller detection delay from the baselines; HyperFlux
  remains demand driven.
- cgroup cases default to a 1 ms `cpu.max` period. This is deliberately more
  favorable to cgroup than Linux's common 100 ms CFS bandwidth period because
  the experiment is about core-budget actuation under burst, not about making
  the baseline absorb avoidable 100 ms throttle stalls.

Each result root includes `FAIRNESS.md` and matching `run.env` fields so these
constraints stay attached to the data.

## Prerequisites

The delegated runners own their normal dependency checks:

```bash
bench/fc-memcached/install-deps.sh --check
eval/memcached/scripts/install-deps.sh --check
```

The cgroup lanes require cgroup v2 and permission to create/write cgroups under
`/sys/fs/cgroup`. The script uses `sudo -n` for privileged cgroup writes when
the current user cannot write directly.

Cloud Hypervisor hotplug requires a CH build that supports `/vm.resize` CPU
hotplug and a guest kernel with ACPI CPU hotplug support. The harness enables a
small guest loop that onlines newly visible CPUs for this lane.

## Independent repeated campaigns

See [the repetition workflow](../common/REPETITIONS.md) for five-run campaigns,
seeded ordering, immutable attempts, paired isolated references, resume and
analysis-only commands. Existing workload launch and reset paths are retained.

`plot_campaign.py` combines the runs of one or more campaigns, for example with stock
memcached and with ours, into `medians.csv`, a figure of all cases and one over time:

```bash
eval/bursty/plot_campaign.py --root <campaign> [<campaign> ...] --out-dir <dir>
```
