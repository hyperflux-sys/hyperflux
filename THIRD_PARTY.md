# Third-party code

HyperFlux's own code is under the [Apache License 2.0](LICENSE), except the
kFlux kernel module in `hyperflux/kflux/`, which is under the
[GNU General Public License, version 2](hyperflux/kflux/LICENSE). The code below
comes from other projects and keeps its own license.

## Copied into this repository

| Path | Upstream | Version | License | Changed here |
| --- | --- | --- | --- | --- |
| `deps/memcached` | [memcached](https://github.com/memcached/memcached) | 1.6.42, `f1674f0231e5d291db474c4ad297f5f069d32521` | BSD-3-Clause (`COPYING`, `LICENSE`); `LICENSE.bipbuffer`, `LICENSE.itoa_ljust` and `vendor/mcmc/LICENSE` cover the parts they name | Yes |
| `deps/wrk2` | [wrk2](https://github.com/giltene/wrk2) | `44a94c17d8e6a0bac8559b53da76848e430cb7a7` | Apache-2.0 (`LICENSE`, `NOTICE`); bundled LuaJIT is MIT (`deps/wrk2/deps/luajit/COPYRIGHT`) | Yes |

Both are used only by the benchmarks. The changes are:

- **memcached** (`memcached.c`, `memcached.h`, `proto_bin.c`): binary-protocol
  responses can carry server-side timestamps. This is off unless
  `MEMCACHED_BINARY_RESPONSE_TIMING=1` is set.
- **wrk2** (`Makefile`, `src/main.h`, `src/wrk.c`, `src/wrk.h`): load phases
  (`--hf-phase`) and periodic samples (`--hf-sample-interval`).

`bench/firecracker-assets/patches/` holds a patch to the Linux kernel. It is
under the kernel's license, GPL-2.0.

`hyperflux/fluxos-std/` holds a patch to the
[Rust standard library](https://github.com/rust-lang/rust/tree/main/library) and files
to add to it, some of them based on its own. They are under its license, MIT or
Apache-2.0. The library itself is not in this repository.

## Git submodules

Git fetches these from their own repositories. None is needed to build or run
HyperFlux itself.

| Path | Project | Used for |
| --- | --- | --- |
| `hyperflux/deps/dpdk` | [DPDK](https://github.com/DPDK/dpdk) | Optional external networking (`dpdk-net` feature) |
| `deps/cloud-hypervisor` | [Cloud Hypervisor](https://github.com/cloud-hypervisor/cloud-hypervisor) | Comparison |
| `deps/dandelion` | [Dandelion](https://github.com/eth-easl/dandelion) | Comparison |
| `deps/hyperlight` | [Hyperlight](https://github.com/hyperlight-dev/hyperlight) | Comparison |
| `deps/nanvix` | [Nanvix](https://github.com/nanvix/nanvix) | Comparison |
| `deps/unikraft` | [Unikraft](https://github.com/unikraft/unikraft) | Comparison |

## Downloaded by the benchmark scripts

Setup scripts download Firecracker, guest kernels, Kata Containers and Cloud
Hypervisor releases when you run them. The TPC-H data generator is not included;
[eval/tpch](eval/tpch/README.md#generate-the-dataset) explains how to get it.
Each has its own license terms.
