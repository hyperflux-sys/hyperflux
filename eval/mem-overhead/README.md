# VM Memory Overhead Experiment

This directory contains a self-contained harness for measuring host-visible memory overhead of hello-world guests across VM technologies.

Shared guest sources, host runners, Unikraft build helpers, and runtime launch adapters live under `eval/common` so this experiment and `eval/cold-start` exercise the same app/runtime matrix.

## What It Measures

The runner starts one long-lived hello-world guest per target, waits for readiness, and samples the host process tree through `/proc/<pid>/smaps_rollup`.

Primary columns:

- `rss_kb_median`: median resident set size across samples.
- `pss_kb_median`: median proportional set size across samples.
- `private_kb_median`: private clean plus private dirty pages.
- `shared_kb_median`: shared clean plus shared dirty pages.
- `configured_guest_memory_kb`: requested guest memory size.
- `rss_minus_configured_guest_kb_median`: RSS minus configured guest memory. This can be negative for VMMs that lazily fault guest RAM.

The default configuration is one vCPU, 128 MiB configured guest memory, seven samples, and a 0.5 second sample interval.

## Targets

| Target | Guest path | Source/runtime path |
| --- | --- | --- |
| `nanvix` | Nanvix `echo-rust-nostd` guest, kept alive with an open stdin pipe | `deps/nanvix` plus `eval/common` launch adapter |
| `hyperlight` | Local no_std Hyperlight guest invoked by a local host runner | `deps/hyperlight`, `eval/common/guests/hyperlight-hello`, `eval/common/host-runners/hyperlight-runner` |
| `cloud-hypervisor` | Shared static Linux `/init` in an initramfs | `deps/cloud-hypervisor`, then installed binary fallback |
| `kata-dragonball` | Shared static Linux `/init` as an OCI rootfs | installed Kata runtime-rs DragonBall shim/config |
| `kata-qemu` | Shared static Linux `/init` as an OCI rootfs | installed Kata QEMU shim/config |
| `dandelion` | Direct Dandelion KVM engine runner holding the smallest x86_64 KVM test ELF | `deps/dandelion`, `eval/common/host-runners/dandelion-kvm-runner` |
| `unikraft-qemu` | Local Unikraft hello app on QEMU TCG | `deps/unikraft`, `eval/common/guests/unikraft-hello` |
| `unikraft-kvm` | Local Unikraft hello app on QEMU KVM | `deps/unikraft`, `eval/common/guests/unikraft-hello` |
| `unikraft-firecracker` | Local Unikraft hello app on Firecracker | `deps/unikraft`, `eval/common/guests/unikraft-hello`, plus Firecracker binary |
| `firecracker` | Shared static Linux `/init` in an initramfs | installed binary fallback unless `deps/firecracker` exists |
| `hyperflux` | Local FluxOS no_std hello guest | `hyperflux/hyperflux-fluxos`, `hyperflux/hyperflux-vmm`, `eval/common/guests/hyperflux-hello` |

The Linux-based VMM targets share `eval/common/guests/linux/hello_init.c` so Cloud Hypervisor, Firecracker, and Kata use the same guest workload. HyperFlux, Hyperlight, Nanvix, and Dandelion require technology-specific hello paths because their guest/programming models differ. The Dandelion row intentionally uses the direct KVM engine runner, not `dandelion_server`, so the footprint excludes the frontend/dispatcher server runtime.

## Usage

List targets:

```bash
make -C eval/mem-overhead list
```

Build local assets and run the full matrix:

```bash
make -C eval/mem-overhead run OUT=results/$(date -u +%Y%m%dT%H%M%SZ)
```

Or call the script directly:

```bash
eval/mem-overhead/scripts/run-matrix.py --targets all --out eval/mem-overhead/results/latest --samples 7
```

Use `--build` to build missing local artifacts from the vendored source trees:

```bash
eval/mem-overhead/scripts/run-matrix.py --targets hyperflux,dandelion,nanvix --build --out eval/mem-overhead/results/build-check
```

Install the pinned KraftKit CLI used for local toolchain experiments:

```bash
eval/common/scripts/install-kraftkit.sh
```

Build the Unikraft hello app directly from the vendored source tree:

```bash
eval/common/scripts/build-unikraft-hello.sh all
```

Outputs:

- `summary.csv`: one row per target.
- `manifest.json`: host facts, configuration, target metadata, and full result objects.
- `<target>/samples.jsonl`: raw per-sample memory data.
- `<target>/result.json`: single-target result, including skip/failure reason.

## Reproducibility Notes

- The harness prefers binaries built from `deps/` whenever they exist.
- Kata currently uses the installed `/opt/kata` runtime tree because Kata QEMU/DragonBall shims and configs are not vendored under `deps/`.
- Direct Firecracker currently uses `/opt/kata/bin/firecracker` unless a `deps/firecracker` build is added.
- Direct Cloud Hypervisor uses `deps/cloud-hypervisor/target/release/cloud-hypervisor` when built, otherwise the installed Kata copy.
- Direct Linux VMM targets use `/opt/kata/share/kata-containers/vmlinux.container` as the guest kernel. This keeps Cloud Hypervisor and Firecracker comparable on the current host, but the kernel is a host prerequisite rather than a vendored artifact.
- KraftKit is pinned to v0.12.13 by `eval/common/scripts/install-kraftkit.sh` and installed under `eval/mem-overhead/tools/kraftkit/`.
- Unikraft is built directly with `deps/unikraft/Makefile`; the local Kraftfile documents the intended KraftKit shape, but the make path avoids registry/package fetches.
- `unikraft-qemu` and `unikraft-kvm` use the same QEMU-target Unikraft image; the harness launches it with QEMU TCG or QEMU KVM respectively. `unikraft-firecracker` uses a Firecracker-target Unikraft image.
