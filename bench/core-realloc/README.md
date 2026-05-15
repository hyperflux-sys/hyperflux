# core-realloc benchmarks

Measures the latency of conventional CPU hotplug paths used by commodity VM
and VM-backed-container stacks. These numbers motivate why HyperFlux measures
core reallocation in microseconds instead of treating guest-ACPI hotplug as the
allocation primitive.

This directory currently contains two comparator lanes:

| Script | What it measures |
|---|---|
| `install-cloud-hypervisor.sh` | Installs Cloud Hypervisor release binaries under `/opt/cloud-hypervisor/<version>/` and updates `/opt/cloud-hypervisor/current`. |
| `install-kata.sh` | Installs the Kata static release under `/opt/kata-<version>/`, updates `/opt/kata`, and creates per-backend shim wrappers for the installed Kata configs. |
| `cloud-hypervisor-hotplug.sh` | Cloud Hypervisor `--cpus boot=...,max=...` plus `/vm.resize` CPU add/remove latency, with guest-visible CPU online state observed through a serial initramfs probe. |
| `kata-hotplug.sh` | Kata CPU update latency through Docker or nerdctl, with selectable Kata hypervisor backend and guest-visible CPU online state observed from inside the Kata sandbox container. |

The scripts report two timings:

- `api_ns`: host-side control call latency (`/vm.resize`, `docker update`, or `nerdctl update`).
- `guest_visible_ns`: elapsed time from just before the host-side call until the guest observer reports the target online CPU count.

For end-to-end cost, use `guest_visible_ns`: it includes the control-plane
call, VMM/runtime work, guest notification, and guest CPU-online path.

## Cloud Hypervisor

Cloud Hypervisor documents CPU hotplug as a VM launched with more `max` vCPUs
than boot vCPUs, followed by a resize request. The extra CPUs are advertised to
Linux, and the guest must online newly added CPUs. This benchmark boots a tiny
initramfs that immediately onlines any newly visible CPUs and prints
`HF_HOTPLUG_ONLINE` markers to the serial log.

Install locally:

```bash
just install-cloud-hypervisor
```

Defaults:

- Pins Cloud Hypervisor `v52.0` by default.
- Installs to `/opt/cloud-hypervisor/v52.0/`.
- Updates `/opt/cloud-hypervisor/current`.
- Links `/usr/local/bin/cloud-hypervisor` and `/usr/local/bin/ch-remote`.
- Sets `cap_net_admin` on the installed Cloud Hypervisor binary when `setcap`
  is available. Set `SETCAP_NET_ADMIN=0` to skip this.
- Set `CLOUD_HYPERVISOR_VERSION=latest` only when you intentionally want the
  moving upstream latest release.

```bash
CH_BIN=/opt/cloud-hypervisor/current/bin/cloud-hypervisor \
CH_KERNEL=/path/to/bzImage-or-vmlinux \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_VCPUS=1 TARGET_VCPUS=2 MAX_VCPUS=2 \
  bench/core-realloc/cloud-hypervisor-hotplug.sh
```

If `CH_KERNEL` is unset, the script tries `bench/qemu-assets/vmlinuz`. The
kernel must support ACPI GED CPU hotplug.

Outputs:

```text
results/core-realloc/cloud-hypervisor-<timestamp>/
  run.env
  samples.csv
  summary.csv
  serial.log
  cloud-hypervisor.log
```

## Kata Containers

This lane measures the Kata sandbox VM CPU resize path for any backend whose
Kata config supports dynamic CPU hotplug. Kata maps container CPU constraints to
sandbox VM vCPU sizing/hotplug when the selected hypervisor-backed sandbox
supports it. The benchmark starts a long-running Kata container that prints
guest-visible `/sys/devices/system/cpu/online` changes, then repeatedly updates
the container CPU count.

Install locally:

```bash
just install-kata
```

Defaults:

- Pins Kata Containers `3.30.0` by default.
- Installs to `/opt/kata-3.30.0/`.
- Updates `/opt/kata`.
- Links `/usr/local/bin/containerd-shim-kata-v2` and
  `/usr/local/bin/kata-runtime`.
- Creates backend-specific shim wrappers such as
  `/opt/kata/bin/containerd-shim-kata-qemu-v2` and
  `/opt/kata/bin/containerd-shim-kata-clh-v2`, links them into
  `/usr/local/bin`, and makes each wrapper set `KATA_CONF_FILE` to the matching
  `configuration-<backend>.toml`.
- Repoints `/opt/kata/share/defaults/kata-containers/configuration.toml` to
  `KATA_DEFAULT_BACKEND` inside the installed tree. The default is `qemu`.
- Does not restart Docker/containerd by default. Use
  `RESTART_SERVICES=1 just install-kata` if the container
  runtime cannot see the shim after installation.
- Set `KATA_BACKENDS=auto` to create wrappers for every config shipped by the
  Kata release, or set a comma-separated list such as `KATA_BACKENDS=qemu,clh`.
- Set `KATA_REFRESH_SHIMS_ONLY=1 just install-kata` to add/update wrappers for
  an existing `/opt/kata` installation without downloading a new release.
- Set `KATA_VERSION=latest` only when you intentionally want the moving
  upstream latest release.

```bash
KATA_FRONTEND=docker \
KATA_BACKEND=qemu \
KATA_RUNTIME=io.containerd.kata-qemu.v2 \
IMAGE=busybox:latest \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_CPUS=1 TARGET_CPUS=2 \
  bench/core-realloc/kata-hotplug.sh
```

`KATA_BACKEND` defaults to `qemu`. Supported selector names are:

| `KATA_BACKEND` | Default runtime | Default config | Hotplug behavior |
|---|---|---|---|
| `qemu` | `io.containerd.kata-qemu.v2` | `configuration-qemu.toml` | allowed when `static_sandbox_resource_mgmt=false` |
| `clh` or `cloud-hypervisor` | `io.containerd.kata-clh.v2` | `configuration-clh.toml` | allowed when `static_sandbox_resource_mgmt=false` |
| `dragonball` | `io.containerd.kata-dragonball.v2` | `configuration-dragonball.toml` | allowed only if that config exists and sets `static_sandbox_resource_mgmt=false` |
| `fc` or `firecracker` | `io.containerd.kata-fc.v2` | `configuration-fc.toml` | rejected by default when the shipped config is static-resource |
| `stratovirt` | `io.containerd.kata-stratovirt.v2` | `configuration-stratovirt.toml` | rejected by default when the shipped config is static-resource |
| `remote` | `io.containerd.kata-remote.v2` | `configuration-remote.toml` | rejected by default when the shipped config is static-resource |

The script fails closed unless the selected config's `[hypervisor.<name>]`
matches the backend and `static_sandbox_resource_mgmt=false`. This prevents
accidentally reporting a static-resource backend as a CPU-hotplug benchmark.
Dragonball has one additional guard: the installed shim must be a real
runtime-rs/Dragonball build. The default Kata 3.30.0 static package on this
host contains Dragonball kernel artifacts but the Go shim maps Dragonball to
Kata's mock hypervisor, so `KATA_BACKEND=dragonball` is rejected until a
runtime-rs/Dragonball build is installed.
Set `KATA_REQUIRE_DYNAMIC_HOTPLUG=0` only for debugging a custom backend; those
numbers are not valid hotplug measurements unless the guest online count
actually changes.
The script also records `kata_guest_cpu_offset_resolved` in `run.env`; on some
Kata configurations, the guest-visible online CPU count is offset from the
frontend `--cpus` request, and the benchmark waits for the guest-visible target.
`KATA_FRONTEND=auto` picks Docker first, then nerdctl. If the frontend's native
CPU update command is not the right path for your Kata installation, set
`KATA_UPDATE_CMD` to a shell snippet. The snippet receives `TARGET_CPUS` and
`CONTAINER_NAME` in its environment.

Example Cloud Hypervisor-backed Kata run:

```bash
KATA_BACKEND=clh KATA_FRONTEND=docker \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_CPUS=1 TARGET_CPUS=2 \
  bench/core-realloc/kata-hotplug.sh
```

Example:

```bash
KATA_UPDATE_CMD='docker update --cpus "${TARGET_CPUS}" "${CONTAINER_NAME}"' \
  bench/core-realloc/kata-hotplug.sh
```

Outputs:

```text
results/core-realloc/kata-<backend>-<timestamp>/
  run.env
  samples.csv
  summary.csv
  guest.log
  runtime.log
```

## Interpretation

These are not HyperFlux dataplane measurements. They are intentionally
conventional hotplug baselines:

- Cloud Hypervisor exercises VMM resize plus guest CPU online.
- Kata exercises container-runtime update plus the selected sandbox VM backend's
  CPU resize path.
- HyperFlux core transfers should be compared against these only as a motivation/timescale
  gap, not as an apples-to-apples implementation of HyperFlux's forced-preempt
  donor-to-recipient transfer.

Related:

- `bench/park-wake/` measures HyperFlux's lower-level park/wake mechanism.
