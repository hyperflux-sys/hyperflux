# Memcached on Linux

This directory has the shared memcached load generator and the scripts that build
memcached for the Linux, Firecracker and Cloud Hypervisor baselines.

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
  `build-upstream-static.sh` is an old name for the same script.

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

It checks dependencies, builds upstream memcached, builds `memcached-driver`, starts the daemon, runs the shared generator with `--backend-label linux`, and writes results under `results/memcached-linux/<timestamp>/`.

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

Linux upstream memcached and `hyperflux/apps/memcached_hyperflux` are both driven by `eval/memcached/src/bin/memcached-driver.rs`. Backend labels are metadata only; request generation, key distribution, YCSB mix, warmup, pacing, and output schema must remain identical.

## Verification

```bash
cargo test --manifest-path eval/memcached/Cargo.toml
MEMCACHED_UPSTREAM_BIN=eval/memcached/build/upstream/install/bin/memcached \
  cargo test --manifest-path eval/memcached/Cargo.toml --test upstream_binary_protocol
RATE_RPS=100 DURATION=1 KEYSPACE=100 WARMUP_OPS=100 CONNECTIONS=2 \
  bench/memcached-linux/run.sh
```
