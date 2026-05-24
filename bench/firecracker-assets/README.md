# Firecracker Assets

This directory holds local Firecracker guest-kernel artifacts for benchmark runs.

Download the default guest kernel with:

```bash
bench/firecracker-assets/download-kernel.sh
```

The script downloads the latest Firecracker CI `vmlinux-*` image for the current
architecture and writes a stable copy at:

```text
bench/firecracker-assets/vmlinux
```

`bench/thread-spawn/scripts/run-firecracker.sh` uses that path by default, so
Firecracker runs do not need `THREAD_SPAWN_FIRECRACKER_KERNEL` unless you want
to override the kernel.

Build the default Firecracker binary with:

```bash
bench/firecracker-assets/build-firecracker.sh
```

The script builds the Firecracker source under `src/` and installs the benchmark
binary at:

```text
bench/firecracker-assets/bin/firecracker
```

`bench/thread-spawn/scripts/run-firecracker.sh` uses that binary by default and
will invoke the build script automatically if the binary is missing. If `src/`
does not exist yet, the build script clones Firecracker first. Set
`FIRECRACKER_GIT_REF` to pin a specific tag or commit before building.

Build the memcached timing guest kernel with:

```bash
bench/firecracker-assets/build-memcached-timing-kernel.sh
```

The script downloads Linux 6.1.x source, applies the small
`sock_def_readable()` timestamp patch under `patches/`, uses the Firecracker CI
guest config, and writes:

```text
bench/firecracker-assets/vmlinux-memcached-timing
```

The Firecracker memcached harness selects this kernel automatically when
`SERVER_TIMING_RX_SOURCE=kernel` so the reported `server_rx_ready_*` metric is
kernel-internal.
