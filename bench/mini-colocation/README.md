# mini-colocation benchmark harness

This folder contains a small wrapper harness for one-LC/one-BE comparisons.

## Modes

| Mode | Status | Meaning |
|---|---|---|
| `fc-alone` | runnable for `memcached`, `webserver` | One Firecracker LC VM with 8 vCPUs pinned to the LC core set. |
| `ch-alone` | runnable for `memcached` | One Cloud Hypervisor LC VM with 8 vCPUs pinned to the LC core set. `--ch-net-mode tap` uses regular virtio-net TAP; `--ch-net-mode vhost-user-net` uses the Cloud Hypervisor vhost-user-net backend for the high-throughput host/guest path. |
| `fc-static` | runnable for `lc=memcached, be=x264` | Two Firecracker VMs launched together. Static allocation is a shared core mask, not a split: by default both LC and BE have 8 vCPUs and both are pinned over cores `0-7`. |
| `ch-static` | runnable for `lc=memcached, be=x264` | Two Cloud Hypervisor VMs launched together with the same static semantics as `fc-static`: by default both VMs have 8 vCPUs and both are pinned over cores `0-7`. Supports both `tap` and `vhost-user-net` network modes. |
| `hyperflux-alone` | runnable for `memcached`, `webserver` | One HyperFlux LC VM, no BE donor. Used for no-colocation baselines, including no-spin and spin8 memcached runs. |
| `hyperflux` | runnable for `lc=memcached`, `lc=webserver`, and `lc=tpch`, `be=tpch` or `be=x264` | HyperFlux LC+BE colocation with LC `guaranteed_cores=4`, BE `guaranteed_cores=0`, both `vcpus_max=8`, and `spinning_vcpus=0`. The wrapper sets the Fluxion bounded pool to 11 cores, which leaves 8 VM cores after the control/dataplane/network reservations. |

`tpch` and the common typo `tcph` are accepted as app names. As LC, TPC-H uses
the open-loop `tpch_lc` Q1 adapter and the host target-rate driver shape. As
BE, TPC-H uses the existing closed-loop/saturating `tpch_continuous` donor.
Firecracker TPC-H is recognized but intentionally fails with an explicit
message until the Linux TPC-H payload and runner land. Firecracker static
colocation currently supports the memcached+x264 comparison lane; webserver+x264
needs the same start-barrier hook added to `bench/fc-webserver/run.sh`.
Cloud Hypervisor alone mode currently supports memcached only. Cloud Hypervisor
static colocation currently supports memcached+x264 only. Webserver and TPC-H
need separate Linux guest payload runners before they can be enabled.

## Load model

- LC mode: open-loop load only. `memcached` uses the shared memcached rate
  generator; `webserver` uses wrk2. `--rate*` controls offered load.
- BE mode: closed-loop/saturating work. TPC-H uses `tpch_continuous` and counts
  whole Q1 queries by default (`TPCH_MODE=query_barrier`).
  `TPCH_MODE=partition_scan` instead counts each worker's scan of its share of
  the table, so the two throughputs are not comparable. x264 uses the shared
  `eval/x264` closed-loop driver against the HyperFlux x264 guest so the
  driver/encoder path matches the standalone x264 benchmarks.
- TPC-H as LC is Q1-only in this wrapper and is intended for load sweeps, not
  for the closed-loop donor-harm path.
- Firecracker `fc-static` applies the same LC step load shape as HyperFlux:
  pre low load, burst high load, and post low load. The harness boots both VMs,
  waits until both TCP endpoints are ready, then releases both host drivers
  through a shared start barrier. The LC and BE host drivers use separate
  physical-core groups by default.
- `--clean-window` replaces the legacy step shape with
  `prime -> drain -> measure -> cooldown`. `prime` sends unmeasured LC traffic
  at `--prime-rate`, `drain` sends zero LC traffic so earlier backlog can clear,
  `measure` is the only measured LC phase, and `cooldown` sends zero LC traffic
  for cleanup. In this mode the total run duration is the sum of
  `--prime`, `--drain`, `--measure`, and `--cooldown`.
- Firecracker host drivers are pinned away from the VM app-core mask by default
  while staying in the same NUMA node as the VM cores. If the host exposes SMT
  sibling topology, the default also avoids sibling logical CPUs of the VM app
  cores. For example, with VM cores `0-7` on the current 64-CPU host, the
  loadgen default resolves to the pool `8-15,40-47`; `fc-static` then splits
  that pool into LC `8-11,40-43` and BE `12-15,44-47`.

## Examples

Run LC alone on Firecracker with 8 LC cores. The wrapper expands `--rate`
into the selected phase shape; for legacy runs that is warmup/pre/burst/post,
and for clean-window runs that is prime/drain/measure/cooldown.

```bash
bench/mini-colocation/run.sh --mode fc-alone --lc memcached --rate 32000 --duration 30
bench/mini-colocation/run.sh --mode fc-alone --lc webserver --rate 32000 --duration 30

bench/mini-colocation/run.sh --mode fc-alone --lc memcached --rate 50000 \
  --clean-window --prime-rate 10000 --prime 10 --drain 10 --measure 10 --cooldown 10
```

Run LC alone on Cloud Hypervisor with the regular TAP network or the
vhost-user-net fast path:

```bash
bench/mini-colocation/run.sh --mode ch-alone --lc memcached --rate 32000 \
  --duration 30 --ch-net-mode tap

bench/mini-colocation/run.sh --mode ch-alone --lc memcached --rate 32000 \
  --duration 30 --ch-net-mode vhost-user-net
```

Run static Cloud Hypervisor memcached+x264 colocation on one shared 8-core set:

```bash
bench/mini-colocation/run.sh --mode ch-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30 --ch-net-mode tap

bench/mini-colocation/run.sh --mode ch-static --lc memcached --be x264 \
  --rate-high 50000 --clean-window --prime-rate 10000 \
  --be-phase burst --ch-net-mode vhost-user-net
```

Run static Firecracker memcached+x264 colocation on one shared 8-core set:

```bash
bench/mini-colocation/run.sh --mode fc-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30

bench/mini-colocation/run.sh --mode fc-static --lc memcached --be x264 \
  --rate-high 50000 --clean-window --prime-rate 10000 --be-phase burst

MINI_FC_STATIC_CORES=8-15 MINI_FC_STATIC_VCPUS=8 \
bench/mini-colocation/run.sh --mode fc-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30
```

Run HyperFlux LC+TPC-H colocation:

```bash
bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be tpch \
  --rate-low 5000 --rate-high 32000 --duration 30

bench/mini-colocation/run.sh --mode hyperflux --lc webserver --be tpch \
  --rate-low 5000 --rate-high 50000 --duration 30 --actuation kflux

# TPC-H as LC uses the open-loop Q1 adapter.
bench/mini-colocation/run.sh --mode hyperflux --lc tpch --be x264 \
  --rate-low 10 --rate-high 500 --duration 30
```

Run HyperFlux LC+x264 colocation:

```bash
bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30

X264_CONNECTIONS=8 X264_WORKERS=8 \
bench/mini-colocation/run.sh --mode hyperflux --lc webserver --be x264 \
  --rate-low 5000 --rate-high 50000 --duration 30 --actuation kflux

X264_CONNECTIONS=8 X264_WORKERS=8 \
bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be x264 \
  --rate-high 50000 --clean-window --prime-rate 10000 --be-phase burst
```

Run HyperFlux LC-alone baselines:

```bash
bench/mini-colocation/run.sh --mode hyperflux-alone --lc memcached --rate 50000 \
  --clean-window --prime-rate 10000 --hf-lc-guaranteed-cores 8 --hf-lc-spinning-vcpus 0

bench/mini-colocation/run.sh --mode hyperflux-alone --lc memcached --rate 50000 \
  --clean-window --prime-rate 10000 --hf-lc-guaranteed-cores 8 --hf-lc-spinning-vcpus 8
```

Sweep LC load:

```bash
bench/mini-colocation/sweep-load.sh --mode fc-alone --lc memcached \
  --rates "10000 20000 32000 50000" --duration 30

bench/mini-colocation/sweep-load.sh --mode ch-alone --lc memcached \
  --rates "10000 20000 32000 50000" --duration 30 --ch-net-mode tap

bench/mini-colocation/sweep-load.sh --mode ch-alone --lc memcached \
  --rates "10000 20000 32000 50000" --duration 30 --ch-net-mode vhost-user-net

bench/mini-colocation/sweep-load.sh --mode ch-static --lc memcached --be x264 \
  --rates "10000 20000 32000" --duration 30 --ch-net-mode tap

bench/mini-colocation/sweep-load.sh --mode ch-static --lc memcached --be x264 \
  --rates "10000 20000 32000" --duration 30 --ch-net-mode vhost-user-net

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc webserver --be tpch \
  --rates "32000 50000" --rate-low 5000 --duration 30

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc memcached --be x264 \
  --rates "16000 32000" --rate-low 5000 --duration 30

bench/mini-colocation/sweep-load.sh --mode fc-static --lc memcached --be x264 \
  --rates "10000 20000 32000" --constant-rate --duration 30

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc memcached --be x264 \
  --rates "10000 20000 40000 60000" --clean-window --prime-rate 10000 --be-phase burst
```

Run the full memcached+x264 matrix and extract CSV metrics:

```bash
bench/mini-colocation/run-memcached-x264-matrix.sh \
  --rates "10000 20000 30000 40000 50000 60000 70000 80000 90000 100000"

bench/mini-colocation/extract-memcached-x264-matrix.py \
  --root results/mini-colocation/memcached-x264-full-YYYYMMDDTHHMMSSZ \
  --out results/mini-colocation/memcached-x264-full-YYYYMMDDTHHMMSSZ/metrics.csv \
  --median-out results/mini-colocation/memcached-x264-full-YYYYMMDDTHHMMSSZ/metrics-median.csv
```

For repeated runs, use a longer measured window and repetitions:

```bash
bench/mini-colocation/run-memcached-x264-matrix.sh \
  --rates "10000 20000 30000 40000 50000 60000 70000 80000 90000 100000" \
  --measure 30 \
  --repetitions 3 \
  --keep-going
```

## Common knobs

- `--lc memcached|webserver|tpch|tcph`
- `--be tpch|tcph|x264`
- `--rate <qps>` for constant-rate `fc-alone`; the value is used for warmup,
  pre, burst, and post unless `--rate-low` or `--rate-high` is explicitly
  supplied.
- `--rate-low <qps>` / `--rate-high <qps>` for HyperFlux, `fc-static`, and
  explicitly phased `fc-alone` step loads.
- `--ch-net-mode tap|vhost-user-net` selects the Cloud Hypervisor network path
  for `ch-alone` and `ch-static`.
- `--duration <seconds>` total run duration. All modes split it into
  warmup/pre/burst/post phases when driven through this wrapper; warmup is
  excluded from latency metrics.
- `--clean-window` uses explicit `--prime`, `--drain`, `--measure`, and
  `--cooldown` durations instead of `--duration`; only `measure` is included in
  LC latency and throughput summaries.
- `bench/mini-colocation/run-memcached-x264-matrix.sh --repetitions <N>`
  repeats the full matrix. Repeated runs are stored under `rep-01/`, `rep-02/`,
  ... and extraction writes per-run `metrics.csv` plus median
  `metrics-median.csv`.
- `bench/mini-colocation/sweep-load.sh --constant-rate` for HyperFlux and
  `fc-static` sweeps where every swept value should be used as both
  `--rate-low` and `--rate-high`.
- `--actuation kflux|affinity` for HyperFlux runs. `kflux` is the evaluation
  default; `affinity` is only for fallback/debug on machines without kFlux.
- `--hf-lc-max-cores`, `--hf-lc-guaranteed-cores`, and
  `--hf-lc-spinning-vcpus` control HyperFlux LC shape for both
  `hyperflux-alone` and `hyperflux` modes.
- `--hf-be-max-cores`, `--hf-be-guaranteed-cores`, and
  `--hf-be-spinning-vcpus` control the HyperFlux BE shape in `hyperflux`
  colocation mode.
- `--hf-lc-guest-elf <path>` and `--hf-be-guest-elf <path>` run a given guest
  binary instead of the app's release build, for example one linked at another
  layout by [layout-sensitivity](../layout-sensitivity/README.md).
- `--out-root <dir>` to choose the result directory root.
- `--dry-run` to generate manifests and delegated scenarios without booting
  anything.

Environment overrides are forwarded to the delegated benchmark scripts. Useful
ones include `FIRECRACKER_BIN`, `FIRECRACKER_KERNEL`, `TPCH_DATASET_DIR`,
and `RUST_LOG`. For x264 BE, use
`X264_CONNECTIONS`, `X264_WORKERS`, `X264_WIDTH`, `X264_HEIGHT`,
`X264_FRAMES`, `X264_QP`, `X264_SEARCH_RANGE`, `X264_SEED`, and
`X264_MAX_CONNECTIONS` to override the generated scenario.

For `fc-static`, `MINI_FC_STATIC_CORES` and `MINI_FC_STATIC_VCPU_CORES`
control the shared host core mask used by both VMs. `MINI_FC_STATIC_VCPUS`
controls each VM's vCPU count; it does not divide the core mask between VMs.
For `ch-alone`, `MINI_CH_ALONE_CORES`, `MINI_CH_ALONE_VCPU_CORES`,
`MINI_CH_ALONE_VCPUS`, `MINI_CH_ALONE_SERVICE_CORES`, and
`MINI_CH_ALONE_DRIVER_CORES` mirror the Firecracker standalone knobs. The
vhost-user-net mode uses Cloud Hypervisor `--net vhost_user=true` plus the
vendored `vhost_user_net` backend; it enables shared memory and hugepages by
default. Set `CH_VHOST_HUGEPAGES=0` if the host is not configured with
hugepages. Set `CH_NET_QUEUES` and `CH_NET_QUEUE_SIZE` to force a common
guest-facing queue shape across TAP and vhost-user-net. The
multi-runtime wrapper pins this to 16 virtio queues and queue size 1024.
For `ch-static`, `MINI_CH_STATIC_CORES`, `MINI_CH_STATIC_VCPU_CORES`,
`MINI_CH_STATIC_VCPUS`, `MINI_CH_STATIC_SERVICE_CORES`, and
`MINI_CH_STATIC_DRIVER_CORES` mirror the Firecracker static knobs.
`MINI_CH_STATIC_LC_DRIVER_CORES` and `MINI_CH_STATIC_BE_DRIVER_CORES` override
the split driver masks directly. `MINI_CH_STATIC_LC_TAP_NAME` and
`MINI_CH_STATIC_BE_TAP_NAME` can override the default per-VM TAP names.
Memcached LC defaults are normalized by the wrapper across `fc-alone`,
`ch-alone`, `fc-static`, `ch-static`, and `hyperflux`: 64 driver connections,
pipeline window 1, YCSB-B, 100000 keys, 256-byte values, 64 MiB cache, seed 1,
and 4096 server connections where the Linux-guest runners need an explicit server limit. Use
`MEMCACHED_CONNECTIONS` for the LC driver if you do not want the generic
`CONNECTIONS` value to apply to memcached; use `MEMCACHED_THREADS` to override
Firecracker memcached server threads. HyperFlux memcached scenarios generate a
per-run `run.cfg` so `CACHE_MB` and `MEMCACHED_MAX_CONNECTIONS`/`MAX_CONNECTIONS`
stay aligned with the Firecracker rows.

For Firecracker driver pinning:
- `MINI_FC_ALONE_DRIVER_CORES=<list>` overrides the `fc-alone` host loadgen
  core mask.
- `MINI_FC_STATIC_DRIVER_CORES=<list>` overrides the `fc-static` host loadgen
  core pool before it is split between LC and BE drivers.
- `MINI_FC_STATIC_LC_DRIVER_CORES=<list>` and
  `MINI_FC_STATIC_BE_DRIVER_CORES=<list>` override the per-driver masks
  directly. The harness rejects LC/BE masks that share a physical core.
- Set any driver-core override to `disabled`, `none`, or `off` to leave that
  driver unpinned.
- If no override is supplied, standalone Firecracker benchmark scripts and the
  mini-colocation wrapper both use `bench/lib/cpu-affinity.sh` to choose
  same-NUMA-node driver cores from the effective VM vCPU core mask
  (`FC_VCPU_CORES`/`MINI_FC_*_VCPU_CORES`, falling back to `FC_CORES` or
  `MINI_FC_*_CORES`). For `fc-static`, the shared pool is split by physical
  core, keeping SMT siblings together on one driver side.
- Load generators run on housekeeping CPUs. The default leaves out isolated
  (`isolcpus`) and tickless (`nohz_full`) CPUs, even if that means another NUMA
  node, and a mask with isolated CPUs is refused: the kernel does not balance
  threads across them, so a client can end up on a single CPU. All launchers
  that place a load generator on this host apply the same rule.

### Optional core-transfer runtime telemetry

Add `--runtime-transfer-telemetry` to a HyperFlux colocation run. This sets
`telemetry.emit_runtime_transfers=true` in the generated scenario. It defaults to
false. The scenario runner enables the collector for its in-process daemon;
`scripts/run-colocation-scenario.sh` passes `--runtime-transfer-telemetry` to its
external daemon. A separately managed daemon needs that flag together with
`--telemetry-output PATH`. Rebuild FluxOS and the real workload binaries to include
the marker; no workload source changes or synthetic replacement are needed.

The endpoint is **recipient guest-runtime resume**, after FluxOS consumes
`Activate`, restores scheduler residency, and publishes `Running`. It proves the
selected guest vCPU executed this runtime path. It does not prove application
execution, request completion, or first-instruction latency. It also does not
prove that execution stayed on the originally selected physical core thereafter.
Schema 2 reports the ordered FluxOS timestamp mapped through the per-vCPU KVM
TSC offset as the primary endpoint. Host observation delay is reported separately;
it does not inflate guest-stamped latency. Legacy schema-1 records remain
observation-only.

See [the measurement contract](../../docs/reference/runtime-transfer-telemetry.md) for
correlation, exclusions, timing, overhead, and validation requirements. Each
snapshot retains raw `runtime_transfer` records in `raw/telemetry.jsonl`. The
colocation script writes `derived/runtime-transfers.json` and includes it in its
aggregate `summary.json`, including failures and incomplete observations.
