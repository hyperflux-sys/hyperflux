# Memcached on Linux

This directory has the shared memcached load generator and the scripts that build
memcached for the Linux, Firecracker and Cloud Hypervisor baselines. Those can also
run [our own server](../../hyperflux/apps/memcached_hyperflux/README.md).

## Source

`deps/memcached` is [memcached](https://github.com/memcached/memcached) 1.6.42,
commit `f1674f0231e5d291db474c4ad297f5f069d32521`, with one local change.
`memcached.c`, `memcached.h` and `proto_bin.c` can add server timestamps to
binary-protocol responses. This is off unless
`MEMCACHED_BINARY_RESPONSE_TIMING=1` is set in memcached's environment. The
Firecracker and Cloud Hypervisor runners turn it on; `SERVER_TIMING=0` turns it
off.

## Build

- `eval/memcached/scripts/install-deps.sh --check` verifies host prerequisites.
  `--install` installs them on Ubuntu and Debian.
- `eval/memcached/scripts/build-upstream.sh` copies the source and builds the
  copy, so `deps/memcached` stays clean.
- The result is dynamically linked. The VM images include the libraries it needs.

Build command:

```bash
eval/memcached/scripts/install-deps.sh --check
eval/memcached/scripts/build-upstream.sh
```

Artifacts:

- Source copy: `eval/memcached/build/upstream/src`
- Build tree: `eval/memcached/build/upstream/obj`
- Install prefix: `eval/memcached/build/upstream/install`
- Daemon: `eval/memcached/build/upstream/install/bin/memcached`
- Build log: `eval/memcached/build/upstream/build.log`
- Build manifest: `eval/memcached/build/upstream/build-manifest.json`
- Runtime dependency capture: embedded in the manifest and mirrored in `eval/memcached/build/upstream/ldd.txt`

The build manifest records the commit of this repository, configure flags, binary path, binary SHA-256, version output, host `uname`, and `ldd` output.

## Launch Policy

`eval/memcached/scripts/launch-upstream.sh` starts only the server. `bench/memcached-linux/run.sh` runs a full benchmark with the shared driver.

The launcher preserves upstream protocol behavior and constrains only the benchmark-relevant resources:

```bash
RUN_DIR=/tmp/memcached-upstream \
SERVER_CORES=0-3 \
THREADS=4 \
CACHE_MB=64 \
MAX_CONNECTIONS=1024 \
LISTEN_ADDR=127.0.0.1 \
PORT=11211 \
  eval/memcached/scripts/launch-upstream.sh
```

Launch flags:

- `-l 127.0.0.1`
- `-p 11211`
- `-U 0` to disable UDP
- `-m $CACHE_MB`
- `-t $THREADS`
- `-c $MAX_CONNECTIONS`
- wrapped with `taskset -c $SERVER_CORES`

`THREADS` defaults to the number of cores in `SERVER_CORES`. The scripts do not disable text protocol in upstream memcached; apples-to-apples semantics come from the shared driver sending binary protocol requests only.

## Benchmark Runner

The bare-metal Linux baseline runner is:

```bash
  bench/memcached-linux/run.sh
```

Scenario-shaped phased load, matching `eval/scenarios/memcached-canonical-short.json`:

```bash
PROFILE=ycsb-b KEYSPACE=100000 VALUE_BYTES=256 CACHE_MB=64 \
CONNECTIONS=64 PIPELINE_WINDOW=1 WARMUP_OPS=0 SEED=1 \
RATE_RPS=32000 \
RATE_PHASES='pre:10:5000:true,burst:10:32000:true,post:10:5000:true' \
SERVER_CORES=0-3 THREADS=4 \
  bench/memcached-linux/run.sh
```

It checks dependencies, builds upstream memcached (or our server with `MEMCACHED_SERVER=ours`), builds `memcached-driver`, starts the daemon, runs the shared generator with `--backend-label linux`, and writes results under `results/memcached-linux/<timestamp>/`.

Canonical defaults:

- Profile: `ycsb-b`
- Keyspace: `100000`
- Value size: `256 B`
- Cache size: `64 MiB`
- Connections: `8`
- Pipeline window: `1`
- Offered load: `10000 RPS`
- Duration: `10 s`
- Seed: `1`
- Server cores: `0-3`
- Threads: `4`

`memcached-driver` also accepts repeatable `--rate-phase NAME:SECONDS:RPS[:MEASURED]` options. The benchmark runner exposes the same feature through comma-separated `RATE_PHASES`.

## Comparison Contract

To compare systems, run the same server on each: `MEMCACHED_SERVER=ours` on the Linux systems. Stock memcached there shows how our server compares with a well-known one. The same client drives both servers: `eval/memcached/src/bin/memcached-driver.rs`. Backend labels are metadata only; request generation, key distribution, YCSB mix, warmup, pacing, and output schema must remain identical.

## Latency Metrics

`summary.json` has two latencies:

- `p50_ns` to `p999_ns` (`rtt_ns` in `latency.csv`) start when the sender gets to a
  request. If the server falls behind, so does the sender: later requests start
  late, and this latency does not show the wait. After 20 ms of delay the sender
  also drops the requests that are due. Older results have only this latency.
- `scheduled_p50_ns` to `scheduled_p999_ns` (`scheduled_latency_ns`) start when the
  schedule wanted the request sent. They rank all `arrivals`: the `unsent_arrivals`
  that the sender dropped count as slower than any reply. `null` means that the
  percentile falls on a request without a reply. Use this one to compare systems
  near or above their capacity.

`phase-accounting.csv` has the sent and unsent requests of each phase.

## Verification

```bash
cargo test --manifest-path eval/memcached/Cargo.toml
MEMCACHED_UPSTREAM_BIN=eval/memcached/build/upstream/install/bin/memcached \
  cargo test --manifest-path eval/memcached/Cargo.toml --test upstream_binary_protocol
RATE_RPS=100 DURATION=1 KEYSPACE=100 WARMUP_OPS=100 CONNECTIONS=2 \
  bench/memcached-linux/run.sh
```
