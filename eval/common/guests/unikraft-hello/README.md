# Unikraft Hello Guest

This is the local Unikraft application used by the memory-overhead matrix.

It builds directly against the vendored Unikraft tree at `deps/unikraft` through Unikraft's make system. `Kraftfile` is kept as documentation for the intended KraftKit project shape, but the reproducible build path is:

```bash
eval/mem-overhead/scripts/build-unikraft-hello.sh all
```

Backends:

- `qemu` and `kvm` share `configs/qemu.config`; the harness chooses QEMU TCG or QEMU KVM at launch time.
- `firecracker` uses `configs/firecracker.config`.

The guest prints `MEM_OVERHEAD_HELLO unikraft` and then stays alive.
