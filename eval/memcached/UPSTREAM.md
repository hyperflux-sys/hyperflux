# Upstream Memcached Provenance And Linux Baseline

This directory owns the shared memcached workload generator and Linux-baseline build helpers. The upstream source checkout remains in `deps/memcached` and must not be patched in place.

## Pinned Source

- Repository: `https://github.com/memcached/memcached.git`
- Version: `1.6.41`
- Commit: `3824603965ecbd38e552a725dbfc4ff38ab40cb2`
- Local path: `deps/memcached`

## Build Policy

- Use `eval/memcached/scripts/install-deps.sh --check` to verify host prerequisites. On Ubuntu/Debian hosts, `eval/memcached/scripts/install-deps.sh --install` installs the required build/runtime tools, including `libevent-dev`.
- Use `eval/memcached/scripts/build-upstream.sh` to copy the upstream checkout into ignored build output before running autotools.
- `eval/memcached/scripts/build-upstream-static.sh` remains as a compatibility wrapper only. The current v1 artifact is a host-linked upstream daemon, not a fully static binary; Firecracker / Cloud Hypervisor rootfs packaging will carry the runtime libraries in a later lane.
- Do not modify files under `deps/memcached`.
- If a patch becomes unavoidable, store it under `eval/memcached/patches/` with a short rationale and apply it to the copied build tree only.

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

The build manifest records the upstream commit, configure flags, binary path, binary SHA-256, version output, host `uname`, and `ldd` output.

## Launch Policy

Use `eval/memcached/scripts/launch-upstream.sh` as the low-level supervised launcher, or `bench/memcached-linux/run.sh` for a full benchmark run through the shared driver.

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
