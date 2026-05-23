# mini-colocation benchmark harness

This folder contains a small wrapper harness for one-LC/one-BE comparisons.

## Modes

| Mode | Status | Meaning |
|---|---|---|
| `fc-alone` | runnable for `memcached`, `webserver` | One Firecracker LC VM with 8 vCPUs pinned to the LC core set. |
| `fc-static` | runnable for `lc=memcached, be=x264` | Two Firecracker VMs launched together. Static allocation is a shared core mask, not a split: by default both LC and BE have 8 vCPUs and both are pinned over cores `0-7`. |
| `hyperflux` | runnable for `lc=memcached` and `lc=webserver`, `be=tpch` or `be=x264` | HyperFlux LC+BE colocation with LC `guaranteed_cores=4`, BE `guaranteed_cores=0`, both `vcpus_max=8`, and `spinning_vcpus=0`. The wrapper sets the Fluxion bounded pool to 11 cores, which leaves 8 VM cores after the control/dataplane/network reservations. |

`tpch` and the common typo `tcph` are accepted as app names, but TPC-H is only
runnable as the BE app in this wrapper today. That is intentional: LC workloads
must be driven open-loop by offered load, while the existing `tpch_continuous`
adapter is a closed-loop/saturating donor and is only valid for BE mode.
Firecracker TPC-H is recognized but intentionally fails with an explicit
message until the Linux TPC-H payload and runner land. Firecracker static
colocation currently supports the memcached+x264 comparison lane; webserver+x264
needs the same start-barrier hook added to `bench/fc-webserver/run.sh`.

## Load model

- LC mode: open-loop load only. `memcached` uses the shared memcached rate
  generator; `webserver` uses wrk2. `--rate*` controls offered load.
- BE mode: closed-loop/saturating work. TPC-H uses `tpch_continuous`; x264
  uses the shared `eval/x264` closed-loop driver against the HyperFlux x264
  guest so the driver/encoder path matches the standalone x264 benchmarks.
- TPC-H as LC is blocked until a host-driven/open-loop TPC-H LC adapter is
  wired into `eval/scenarios`.
- Firecracker `fc-static` applies the same LC step load shape as HyperFlux:
  pre low load, burst high load, and post low load. The harness boots both VMs,
  waits until both TCP endpoints are ready, then releases both host drivers
  through a shared start barrier. The LC and BE host drivers use separate
  physical-core groups by default.
- Firecracker host drivers are pinned away from the VM app-core mask by default
  while staying in the same NUMA node as the VM cores. If the host exposes SMT
  sibling topology, the default also avoids sibling logical CPUs of the VM app
  cores. For example, with VM cores `0-7` on the current 64-CPU host, the
  loadgen default resolves to the pool `8-15,40-47`; `fc-static` then splits
  that pool into LC `8-11,40-43` and BE `12-15,44-47`.

## Examples

Run LC alone on Firecracker with 8 LC cores. The wrapper expands `--rate`
into the same warmup/pre/burst/post phase shape used by colocation modes; if
`--warmup` is non-zero, warmup is excluded from the driver summary.

```bash
bench/mini-colocation/run.sh --mode fc-alone --lc memcached --rate 32000 --duration 30
bench/mini-colocation/run.sh --mode fc-alone --lc webserver --rate 32000 --duration 30
```

Run static Firecracker memcached+x264 colocation on one shared 8-core set:

```bash
bench/mini-colocation/run.sh --mode fc-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30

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

# TPC-H as LC intentionally fails closed until the open-loop LC adapter lands.
bench/mini-colocation/run.sh --mode hyperflux --lc tpch --be tpch --duration 30
```

Run HyperFlux LC+x264 colocation:

```bash
bench/mini-colocation/run.sh --mode hyperflux --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30

X264_CONNECTIONS=8 X264_WORKERS=8 \
bench/mini-colocation/run.sh --mode hyperflux --lc webserver --be x264 \
  --rate-low 5000 --rate-high 50000 --duration 30 --actuation kflux
```

Sweep LC load:

```bash
bench/mini-colocation/sweep-load.sh --mode fc-alone --lc memcached \
  --rates "10000 20000 32000 50000" --duration 30

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc webserver --be tpch \
  --rates "32000 50000" --rate-low 5000 --duration 30

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc memcached --be x264 \
  --rates "16000 32000" --rate-low 5000 --duration 30

bench/mini-colocation/sweep-load.sh --mode fc-static --lc memcached --be x264 \
  --rates "10000 20000 32000" --constant-rate --duration 30
```

## Common knobs

- `--lc memcached|webserver|tpch|tcph`
- `--be tpch|tcph|x264`
- `--rate <qps>` for constant-rate `fc-alone`; the value is used for warmup,
  pre, burst, and post unless `--rate-low` or `--rate-high` is explicitly
  supplied.
- `--rate-low <qps>` / `--rate-high <qps>` for HyperFlux, `fc-static`, and
  explicitly phased `fc-alone` step loads.
- `--duration <seconds>` total run duration. All modes split it into
  warmup/pre/burst/post phases when driven through this wrapper; warmup is
  excluded from latency metrics.
- `bench/mini-colocation/sweep-load.sh --constant-rate` for HyperFlux and
  `fc-static` sweeps where every swept value should be used as both
  `--rate-low` and `--rate-high`.
- `--actuation kflux|affinity` for HyperFlux runs. `kflux` is the evaluation
  default; `affinity` is only for fallback/debug on machines without kFlux.
- `--out-root <dir>` to choose the result directory root.
- `--dry-run` to generate manifests and delegated scenarios without booting
  anything.

Environment overrides are forwarded to the delegated benchmark scripts. Useful
ones include `FIRECRACKER_BIN`, `FIRECRACKER_KERNEL`, `TPCH_DATASET_DIR`,
`COLOCATION_KFLUX_TEST_MODE`, and `RUST_LOG`. For x264 BE, use
`X264_CONNECTIONS`, `X264_WORKERS`, `X264_WIDTH`, `X264_HEIGHT`,
`X264_FRAMES`, `X264_QP`, `X264_SEARCH_RANGE`, `X264_SEED`, and
`X264_MAX_CONNECTIONS` to override the generated scenario.

For `fc-static`, `MINI_FC_STATIC_CORES` and `MINI_FC_STATIC_VCPU_CORES`
control the shared host core mask used by both VMs. `MINI_FC_STATIC_VCPUS`
controls each VM's vCPU count; it does not divide the core mask between VMs.
Memcached LC defaults are normalized by the wrapper across `fc-alone`,
`fc-static`, and `hyperflux`: 64 driver connections, pipeline window 1,
YCSB-B, 100000 keys, 256-byte values, 64 MiB cache, seed 1, and 4096 server
connections where the Firecracker runner needs an explicit server limit. Use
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
