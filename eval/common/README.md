# Shared Hello VM Matrix

This directory holds the shared hello-world assets and launch adapters used by:

- `eval/mem-overhead`
- `eval/cold-start`

The goal is to keep the runtime matrix and guest app surface identical across experiments.

## Contents

- `hello_matrix.py`: Python launch/build adapters for Nanvix, Hyperlight, Cloud Hypervisor, Kata DragonBall, Kata QEMU, Dandelion, Unikraft QEMU/KVM/Firecracker, Firecracker, and HyperFlux.
- `guests/linux/hello_init.c`: shared static Linux `/init` used by Cloud Hypervisor, Firecracker, and Kata.
- `guests/unikraft-hello`: local Unikraft hello app built directly against `deps/unikraft`.
- `guests/hyperlight-hello`: local Hyperlight no_std hello guest.
- `guests/hyperflux-hello`: local FluxOS no_std hello guest for footprint runs.
- `guests/dandelion`: local Dandelion preload config for server-mode diagnostics.
- `host-runners`: local host launchers for Hyperlight, HyperFlux, and the direct Dandelion KVM engine benchmark. The memory-overhead Dandelion row uses the direct KVM runner rather than `dandelion_server` to exclude the frontend/dispatcher runtime.
- `scripts/build-unikraft-hello.sh`: reproducible Unikraft make-based build helper.
- `scripts/install-kraftkit.sh`: pinned KraftKit install helper.

Build products go under `eval/common/build` and are intentionally ignored.

`testbeds/` is separate from the hello matrix: it holds the testbed profiles and
the two-host setup guide for networked experiments
([testbeds/README.md](testbeds/README.md)).
