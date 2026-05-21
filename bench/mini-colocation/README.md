# mini-colocation benchmark harness

This folder contains a small wrapper harness for one-LC/one-BE comparisons.

## Modes

| Mode | Status | Meaning |
|---|---|---|
| `fc-alone` | runnable for `memcached`, `webserver` | One Firecracker LC VM with 8 vCPUs pinned to the LC core set. |
| `fc-static` | scaffolded, currently blocked for `be=tpch` | Intended static Firecracker fleet: LC and BE VMs share one 8-core budget with fixed 4+4 allocation. The repo does not yet have a Firecracker/Linux TPC-H BE runner, so this mode fails closed for now. |
| `hyperflux` | runnable for `lc=memcached` and `lc=webserver`, `be=tpch` | HyperFlux LC+BE colocation with LC `guaranteed_cores=4`, BE `guaranteed_cores=0`, both `vcpus_max=8`, and `spinning_vcpus=0`. The wrapper sets the Fluxion bounded pool to 11 cores, which leaves 8 VM cores after the control/dataplane/network reservations. |

`tpch` and the common typo `tcph` are accepted as app names, but TPC-H is only
runnable as the BE app in this wrapper today. That is intentional: LC workloads
must be driven open-loop by offered load, while the existing `tpch_continuous`
adapter is a closed-loop/saturating donor and is only valid for BE mode.
Firecracker TPC-H is recognized but intentionally fails with an explicit
message until the Linux TPC-H payload and runner land.

## Load model

- LC mode: open-loop load only. `memcached` uses the shared memcached rate
  generator; `webserver` uses wrk2. `--rate*` controls offered load.
- BE mode: closed-loop/saturating work. TPC-H uses `tpch_continuous` so the
  donor keeps work available and measures throughput under allocation changes.
- TPC-H as LC is blocked until a host-driven/open-loop TPC-H LC adapter is
  wired into `eval/scenarios`.

## Examples

Run LC alone on Firecracker with 8 LC cores:

```bash
bench/mini-colocation/run.sh --mode fc-alone --lc memcached --rate 32000 --duration 30
bench/mini-colocation/run.sh --mode fc-alone --lc webserver --rate 32000 --duration 30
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

Sweep LC load:

```bash
bench/mini-colocation/sweep-load.sh --mode fc-alone --lc memcached \
  --rates "10000 20000 32000 50000" --duration 30

bench/mini-colocation/sweep-load.sh --mode hyperflux --lc webserver --be tpch \
  --rates "32000 50000" --rate-low 5000 --duration 30
```

## Common knobs

- `--lc memcached|webserver|tpch|tcph`
- `--be tpch|tcph`
- `--rate <qps>` for `fc-alone`
- `--rate-low <qps>` / `--rate-high <qps>` for HyperFlux step loads
- `--duration <seconds>` total measured duration. HyperFlux step loads split it
  into pre/burst/post phases unless phase durations are supplied explicitly.
- `--actuation kflux|affinity` for HyperFlux runs. `kflux` is the evaluation
  default; `affinity` is only for fallback/debug on machines without kFlux.
- `--out-root <dir>` to choose the result directory root.
- `--dry-run` to generate `run.env` and, for HyperFlux, the scenario JSON
  without booting anything.

Environment overrides are forwarded to the delegated benchmark scripts. Useful
ones include `FIRECRACKER_BIN`, `FIRECRACKER_KERNEL`, `TPCH_DATASET_DIR`,
`COLOCATION_KFLUX_TEST_MODE`, and `RUST_LOG`.
