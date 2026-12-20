# Experiments

Each experiment here answers one question, usually across several workloads or
systems. They build on the smaller benchmarks in [`bench/`](../bench/README.md).

New here? Start with [Reproducing the benchmarks](../docs/reproducing.md). It
covers machine setup, inputs and a first run.

## Experiments

| Directory | What it measures |
| --- | --- |
| [`cold-start/`](cold-start/README.md) | Time to start a small VM on HyperFlux and other systems |
| [`warm-start/`](warm-start/README.md) | The same from each system's pre-started or saved state |
| [`burst-startup/`](burst-startup/README.md) | Start delay when thousands of VMs are requested at once |
| [`mem-overhead/`](mem-overhead/README.md) | Host memory used by a small VM on HyperFlux and other systems |
| [`core-transfer-colocation/`](core-transfer-colocation/README.md) | Time to move a core between two busy VMs |
| [`alone-measure/`](alone-measure/README.md) | Latency of each latency-critical program without a neighbor |
| [`colocation-sweep/`](colocation-sweep/README.md) | Latency over a range of loads with a best-effort VM |
| [`multi-runtime/`](multi-runtime/README.md) | The same pairing on HyperFlux, Firecracker and Cloud Hypervisor |
| [`bursty/`](bursty/README.md) | Latency and core movement when load changes suddenly |
| [`colocation-2x2/`](colocation-2x2/README.md) | Two latency-critical and two best-effort VMs together |
| [`resource-efficiency/`](resource-efficiency/README.md) | Lending out cores while a request waits for the network |
| [`policy-sensitivity/`](policy-sensitivity/README.md) | Effect of allocation settings under steady load |
| [`policy-transient/`](policy-transient/README.md) | Effect of allocation settings while load changes |
| [`packet-net/`](packet-net/README.md) | Networking latency and throughput |

## Shared pieces

| Directory | Contents |
| --- | --- |
| [`common/`](common/README.md) | Small guests and launch code for the cross-system comparisons |
| [`common/REPETITIONS.md`](common/REPETITIONS.md) | Repeated runs with fresh VMs and shuffled order |
| [`common/testbeds/`](common/testbeds/README.md) | Running load generators on a second machine |
| `scenarios/` | Runs a set of VMs and loads described in JSON ([format](../docs/reference/scenarios-schema.md)) |
| [`tpch/`](tpch/README.md) | TPC-H data, query programs and load generator |
| [`memcached/`](memcached/UPSTREAM.md) | Memcached load generator and Linux build |
| [`x264/`](x264/README.md), `webserver/` | Load generators for the video encoder and web server |
| `lc-common/`, `snapshots/` | Request arrival times, and result directory layout |

## Recording a command

`eval/run.sh` runs any command and keeps its output with a description of the
machine:

```bash
eval/run.sh NAME ACTUATION [LABEL] -- COMMAND...
eval/run.sh startup kflux pilot -- bench/vm-startup/run.sh
```

`ACTUATION` records how cores are assigned, for example `kflux` or `affinity`. It
is a label and does not change the command. The run directory is
`results/NAME/YYYY-MM-DD/HHMMSS-ACTUATION-LABEL/`:

| File | Contents |
| --- | --- |
| `metadata.env` | Time, hostname, user, kernel, commit, uncommitted changes and labels |
| `command.txt` | The command |
| `stdout.log`, `stderr.log` | Its output |
| `notes.md` | A template for your notes, such as core placement |
