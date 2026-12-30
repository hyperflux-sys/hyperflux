# Multi-Runtime Memcached+x264 Evaluation

This harness runs the comparison matrix for one latency-critical
Memcached workload and one best-effort x264 workload.

## Matrix

LC-alone baselines:

- `fc-alone`
- `ch-alone-tap`
- `ch-alone-vhost-user-net`
- `hyperflux-alone-nospin`
- `hyperflux-alone-spin8`

LC+BE colocation:

- `fc-static`
- `ch-static-tap`
- `ch-static-vhost-user-net`
- `hyperflux-colocated`

The Firecracker and Cloud Hypervisor cases above run stock memcached. Each has a
second case with `-ours` at the end, such as `fc-alone-ours`, that runs the
[server of the HyperFlux guest](../../hyperflux/apps/memcached_hyperflux/README.md) instead.
Compare HyperFlux with these to compare systems with the same server code.

Cloud Hypervisor `tap` is the default network path, and `vhost-user-net` is the
alternative. Which one is faster depends on the load and the host, so show both.

If `vhost-user-net` fails in the local environment, the extractor keeps the
corresponding rows as `missing` rather than silently substituting `tap`. Check
the result root for `CH_VHOST_USER_NET_BLOCKER.md` when these rows are
absent.

## Fairness Contract

The default CPU shape is fixed across the matrix:

- Host placement follows the colocation-sweep convention: service/helper cores
  `0,1,2`, VM allocation cores `3-10`, and host workload/helper cores `11-63`
  (every CPU after the VM cores that is not isolated or tickless).
- Firecracker and Cloud Hypervisor alone: 8 vCPUs pinned over VM cores `3-10`.
- Firecracker and Cloud Hypervisor static colocation: both the LC and BE VMs
  have 8 vCPUs pinned over the same VM-core set `3-10`.
- Cloud Hypervisor TAP and vhost-user-net both use 16 virtio-net queues
  (`CH_NET_QUEUES=16`) and queue size 1024 (`CH_NET_QUEUE_SIZE=1024`). TAP uses
  an 8-pair multiqueue TAP device; vhost-user-net uses the same guest-facing
  queue shape with its host backend pinned to the service core set.
- HyperFlux alone: one Memcached VM with max 8 vCPUs and guaranteed 8 cores.
- HyperFlux colocation: Memcached max 8 / guaranteed 4 cores, x264 max 8 /
  guaranteed 0 cores, on cores `0,1,3-10`: Fluxion runs on
  `0` and `1`, and the VMs share the same eight cores `3-10` as the baselines.
- Host load generators and helper work default to affinity `11-63`; FC/CH
  service or vhost-user-net helper work defaults to `0,1,2`.
- Memcached driver shape is normalized through the mini-colocation runner:
  YCSB-B, 64 connections, pipeline 1, keyspace 100000, 256-byte values, 64 MiB
  cache, seed 1, and max server connections 4096.
- `-ours` cases use a thread per connection, as the HyperFlux guest does. Set
  `MEMCACHED_SERVER_MODEL=epoll` to run them with 8 threads that share connections.
- x264 uses the existing mini-colocation defaults: 4 client connections, 8
  workers for 8-vCPU VMs, 352x288, 8 frames, QP 26, search range 16, seed 1.

The workload pairing is intentionally fixed to Memcached (LC) + x264 (BE). If a
runner rejects that pairing, the matrix is not aligned and should not be used.

## Usage

Run the full default sweep:

```bash
eval/multi-runtime/run.sh
```

Defaults:

- rates: `5000 15000 25000 35000 45000 55000`
- phase model: clean window
- prime/drain/measure/cooldown: `10/10/30/10` seconds
- repetitions: `1`

Useful variants:

```bash
# Generate manifests and validate routing without running workloads.
eval/multi-runtime/run.sh --dry-run

# Re-derive CSVs and plots from an existing result root.
eval/multi-runtime/run.sh --extract-only --out-root eval/multi-runtime/results/<run>

# Run one case.
eval/multi-runtime/run.sh --case ch-static-vhost-user-net

# Run three repetitions.
eval/multi-runtime/run.sh --repetitions 3

# Load generators on a separate client host (all rows, HyperFlux and baselines).
HF_TESTBED=chameleon eval/multi-runtime/run.sh
```

`HF_TESTBED` selects the testbed for every row; the default `same-host` runs the
load generators on the server. Prepare both hosts first, as described in
[eval/common/testbeds](../common/testbeds/README.md).

The runner writes:

- `run.env`: matrix metadata and fairness defaults.
- `metrics.csv`: one row per config/rate/repetition.
- `metrics-median.csv`: median over successful repetitions.
- `figures/multi_runtime_memcached_latency.{png,pdf}`: p50/p99/p999 trend
  plots split into alone and colocated panels.
- `CH_VHOST_USER_NET_BLOCKER.md`, when present: local evidence for skipped
  Cloud Hypervisor vhost-user-net rows.

## Independent repeated campaigns

See [the repetition workflow](../common/REPETITIONS.md) for five-run campaigns,
seeded ordering, immutable attempts, paired isolated references, resume and
analysis-only commands. Existing workload launch and reset paths are retained.
