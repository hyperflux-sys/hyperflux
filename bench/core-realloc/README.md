# core-realloc benchmarks

Measures the latency of conventional CPU hotplug paths used by commodity VM
and VM-backed-container stacks. These numbers motivate why HyperFlux measures
core reallocation in microseconds instead of treating guest-ACPI hotplug as the
allocation primitive.

This directory contains the conventional hotplug baselines plus the HyperFlux
mechanism lane:

| Script | What it measures |
|---|---|
| `install-cloud-hypervisor.sh` | Installs Cloud Hypervisor release binaries under `/opt/cloud-hypervisor/<version>/` and updates `/opt/cloud-hypervisor/current`. |
| `install-kata.sh` | Installs the Kata static release under `/opt/kata-<version>/`, optional Kata runtime-rs under `/opt/kata-rs-<version>/`, and per-backend shim wrappers for both runtime families. |
| `cloud-hypervisor-hotplug.sh` | Cloud Hypervisor `--cpus boot=...,max=...` plus `/vm.resize` CPU add/remove latency, with guest-visible CPU online state observed through a serial initramfs probe. |
| `kata-hotplug.sh` | Kata CPU update latency through Docker or nerdctl, with selectable Kata runtime family and hypervisor backend observed from inside the Kata sandbox container. |
| `hyperflux-core-alloc.sh` | HyperFlux vCPU schedule/deschedule latency through Fluxion's control socket, using an explicitly selected yielding or non-yielding probe and Fluxion actuation backend. |

The scripts report two timings:

- `api_ns`: host-side control call latency (`/vm.resize`, `docker update`, or `nerdctl update`).
- `guest_visible_ns`: elapsed time from just before the host-side call until the guest observer reports the target online CPU count.

For end-to-end cost, use `guest_visible_ns`: it includes the control-plane
call, VMM/runtime work, guest notification, and guest CPU-online path.

For the HyperFlux lane, `total_ns` is the dataplane-side transition interval
reported by Fluxion from fenced host-TSC reads converted with Fluxion's
calibrated `host_tsc_khz`. Operation names map `remove` to
HyperFlux deschedule (park request through reclaim-safe host release) and
`add` to HyperFlux schedule (wake request through completed host activation).
The persistent Unix-socket round trip is recorded in the row detail as
`cycle_api_ns` and is excluded from `total_ns`.

## HyperFlux

The HyperFlux lane measures the mechanism that replaces commodity CPU hotplug:
a vCPU is explicitly de-scheduled, then scheduled again on a selected physical
core. Select the guest with `WORKLOAD`:

| Workload | Guest | Readiness required before measurement |
| --- | --- | --- |
| `non-yielding` (default) | `forced_preempt_probe` | `forced_preempt_probe: busy loop active` |
| `yielding` | `park_timing_probe` | `park_timing_probe: ready` |

The non-yielding probe runs a compute-bound worker. Its main thread yields to
that worker; the worker does not voluntarily yield. This mode requires
`VCPUS=1 TARGET_VCPU=0`, because with multiple vCPUs the selected vCPU could
run the yielding main thread while the worker runs elsewhere. The yielding
probe repeatedly calls `yield_now()` and can acknowledge parking at a
cooperative scheduler boundary. `SPINNING_VCPUS` keeps an idle vCPU resident;
it does not turn a yielding application into a non-yielding workload.

The benchmark boots the selected guest, waits for its matching readiness
marker, activates the target vCPU if necessary, then loops:

1. `deschedule`: request forced park, wait for guest `ParkAck`, and wait for
   the host core to be releasable (`kFlux` parked waiter or affinity unpin).
2. `schedule`: activate the target vCPU on the chosen core and wait until the
   host-side wake completes.

The measured loop uses a single Fluxion `core_alloc_cycle` request per
iteration, so the normal dataplane policy loop cannot auto-wake the VM between
the measured remove and add phases. The client records the two dataplane
intervals separately as `remove` and `add` rows.

Run the default kFlux-backed, non-yielding measurement:

```bash
just bench-core-realloc-hyperflux
```

Run the historical yielding workload separately:

```bash
WORKLOAD=yielding just bench-core-realloc-hyperflux
```

`WORKLOAD=non-yielding` explicitly selects the new default. This backports the
workload distinction from a related prototype without adding its execution backends or
measurement instrumentation. Runs made before this selector used the yielding
probe; do not relabel their results as non-yielding.

Custom configuration:

```bash
WORKLOAD=non-yielding ACTUATION_BACKEND=kflux \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
VCPUS=1 TARGET_VCPU=0 SPINNING_VCPUS=1 MEMORY_MB=64 \
  bench/core-realloc/hyperflux-core-alloc.sh
```

Set `ACTUATION_BACKEND=affinity` to measure the `sched_setaffinity` fallback.
Set `FLUXION_ALLOWED_CORES=2-7` to pin Fluxion's control/dataplane/net and VM
core pool selection to a known CPU set. If `BOOT_CORE` or `WAKE_CORE` is unset,
the client chooses cores from `hf-ctl info`/Fluxion `vm_cores`.
`SPINNING_VCPUS=1` remains the default so the yielding probe stays resident
between deschedule samples; forced park still wins. `PROBE_BINARY` can select a
prebuilt copy of the selected guest. It must emit that workload's readiness
marker; an incompatible guest fails before measurement. `SKIP_BUILD=1` skips
building it. Each run records the selected workload and guest name; the client
also records the actual ELF SHA-256 and readiness marker in `selected.env`.

Outputs:

```text
results/core-realloc/hyperflux-<backend>-<workload>-<timestamp>/
  run.env
  selected.env
  samples.csv
  summary.csv
```

Both `samples.csv` and `summary.csv` include a `workload` column. Summaries
group by backend, workload, operation, and metric, even when `BACKEND_LABEL`
is overridden to the same value for both workloads. Warmup and failed rows
are excluded. Historical files and CH/Kata files without a workload column
retain their original summary format. Use a separate output directory for
each run.

### Measurement contract and limits

`host-schedule-deschedule-v1` preserves the existing Fluxion endpoints:

- `remove`: host request start through ParkAck and reclaim-safe host release.
- `add`: host wake request through completed host activation.

These are two intervals on the same VM/vCPU. They exclude the socket round
trip and do not measure cross-VM donor-to-recipient transfer or first recipient
guest progress. The client leaves `guest_visible_ns` empty. Selecting the
non-yielding probe establishes the workload, not per-sample proof of interrupt
handler entry. This harness does not classify boundary races or provide
interrupt-path timestamps. Report yielding and non-yielding results
separately, using these endpoint names.

### Regression checks

```bash
python3 -m unittest discover -s bench/core-realloc/tests -v
bash -n bench/core-realloc/hyperflux-core-alloc.sh
```

The tests run the real launcher, socket client and CSV summarizer against a
simulated Fluxion peer, replacing only the launcher's host setup/build helpers.
They cover both probes, wrong or premature readiness, single-vCPU admission,
failed cycles, invalid timings, cleanup, and separation of summary populations.
They do not qualify physical latency. A live check on a prepared host must run
both `WORKLOAD` values and retain each run's configuration, guest hash, raw rows,
and summaries. Existing VMM forced-preemption tests cover the reused busy probe.

## Cross-VM HyperFlux transfer

Use `just bench-core-transfer-hyperflux` for the separate two-VM experiment,
with `WORKLOAD=yielding|non-yielding`. It measures the normal HyperFlux transfer
through fresh recipient application progress and validates donor ParkAck and
forced-preemption evidence per attempt. See [the cross-VM contract](cross-vm.md)
for endpoints, prerequisites, exclusions, artifacts and tests.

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

For the full backend-ablation setup, add runtime-rs as well:

```bash
just install-kata-full-ablation
```

If `/opt/kata` is already installed and you only need the Rust-runtime surface:

```bash
just install-kata-rs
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
  Kata release except Go-runtime Dragonball, or set a comma-separated list such
  as `KATA_BACKENDS=qemu,clh`.
- Set `KATA_REFRESH_SHIMS_ONLY=1 just install-kata` to add/update wrappers for
  an existing `/opt/kata` installation without downloading a new release.
- Set `INSTALL_KATA_RS=1` or use `just install-kata-full-ablation` to build
  Kata runtime-rs from the same pinned Kata tag, install it under
  `/opt/kata-rs-3.30.0/`, update `/opt/kata-rs`, and create runtime-rs shim
  wrappers such as `/usr/local/bin/containerd-shim-kata-rs-dragonball-v2`.
  runtime-rs reuses the static release assets from `/opt/kata/share/kata-containers`.
- `KATA_RS_BACKENDS` defaults to `dragonball,qemu,clh`. Dragonball is a
  runtime-rs backend; the Go-runtime static shim is deliberately not used for
  that row because it maps Dragonball to Kata's mock hypervisor.
- The runtime-rs build defaults to `KATA_RS_LIBC=gnu`, which is the reliable
  local ablation path and produces a dynamically linked Rust shim. Set
  `KATA_RS_LIBC=musl` only if you intentionally want a fully static shim; in
  that mode the installer adds the Rust target and installs `musl-tools` on
  apt-based hosts when needed. For the default GNU build, the installer adds
  the Rust target, installs `zlib1g-dev` on apt-based hosts if `libz.a` is
  missing, and passes the host multiarch zlib directory through
  `EXTRA_RUSTFLAGS`; use `KATA_RS_EXTRA_RUSTFLAGS` for additional local linker
  flags.
- Set `KATA_VERSION=latest` only when you intentionally want the moving
  upstream latest release.

```bash
KATA_FRONTEND=docker \
KATA_BACKEND=qemu \
KATA_RUNTIME_FLAVOR=go \
IMAGE=busybox:latest \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_CPUS=1 TARGET_CPUS=2 \
  bench/core-realloc/kata-hotplug.sh
```

`KATA_BACKEND` defaults to `qemu`. `KATA_RUNTIME_FLAVOR` defaults to `go`,
except `KATA_BACKEND=dragonball` defaults to `rs`. Supported selector names are:

| Runtime family | `KATA_BACKEND` | Default runtime | Default config | Hotplug behavior |
|---|---|---|---|---|
| Go | `qemu` | `io.containerd.kata-qemu.v2` | `/opt/kata/.../configuration-qemu.toml` | allowed when `static_sandbox_resource_mgmt=false` |
| Go | `clh` or `cloud-hypervisor` | `io.containerd.kata-clh.v2` | `/opt/kata/.../configuration-clh.toml` | allowed when `static_sandbox_resource_mgmt=false` |
| runtime-rs | `dragonball` | `io.containerd.kata-rs-dragonball.v2` | `/opt/kata-rs/.../runtime-rs/configuration-dragonball.toml` | intended Dragonball row; allowed when dynamic hotplug is configured |
| runtime-rs | `qemu` | `io.containerd.kata-rs-qemu.v2` | `/opt/kata-rs/.../runtime-rs/configuration-qemu-runtime-rs.toml` | comparable runtime-rs control row |
| runtime-rs | `clh` or `cloud-hypervisor` | `io.containerd.kata-rs-clh.v2` | `/opt/kata-rs/.../runtime-rs/configuration-clh-runtime-rs.toml` | comparable runtime-rs control row |
| Either | `fc` or `firecracker` | `io.containerd.kata-fc.v2` or `io.containerd.kata-rs-fc.v2` | backend-specific Firecracker config | rejected by default when the config is static-resource |
| Go | `stratovirt` | `io.containerd.kata-stratovirt.v2` | `/opt/kata/.../configuration-stratovirt.toml` | rejected by default when the shipped config is static-resource |
| Either | `remote` | `io.containerd.kata-remote.v2` or `io.containerd.kata-rs-remote.v2` | backend-specific remote config | rejected by default when the config is static-resource |

The script fails closed unless the selected config's `[hypervisor.<name>]`
matches the backend and `static_sandbox_resource_mgmt=false`. This prevents
accidentally reporting a static-resource backend as a CPU-hotplug benchmark.
Dragonball has one additional guard: the selected shim must be a real
runtime-rs/Dragonball build. The Go runtime's Dragonball selector is not a
valid row for this benchmark.
`KATA_SANDBOX_MODE=auto` uses the regular single-sandbox add/remove loop for
QEMU and Cloud Hypervisor, but uses `fresh` mode for Dragonball. In `fresh`
mode, each iteration starts a new Kata sandbox, measures one add and optional
remove through `docker update --cpus`/`nerdctl update --cpus`, then tears that
sandbox down. This avoids Dragonball's repeated re-add failure after a removed
vCPU while keeping sandbox startup outside the measured interval. Override with
`KATA_SANDBOX_MODE=single` only if you intentionally want to test repeated
hotplug inside one sandbox.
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
KATA_RUNTIME_FLAVOR=go KATA_BACKEND=clh KATA_FRONTEND=docker \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_CPUS=1 TARGET_CPUS=2 \
  bench/core-realloc/kata-hotplug.sh
```

Example runtime-rs/Dragonball run:

```bash
KATA_RUNTIME_FLAVOR=rs KATA_BACKEND=dragonball KATA_FRONTEND=docker \
ITERATIONS=100 WARMUP_ITERATIONS=10 \
BOOT_CPUS=1 TARGET_CPUS=2 \
  bench/core-realloc/kata-hotplug.sh
```

For a fair runtime-family ablation, run runtime-rs rows together:

```bash
for backend in dragonball qemu clh; do
  KATA_RUNTIME_FLAVOR=rs KATA_BACKEND="${backend}" KATA_FRONTEND=docker \
  ITERATIONS=100 WARMUP_ITERATIONS=10 \
  BOOT_CPUS=1 TARGET_CPUS=2 \
    bench/core-realloc/kata-hotplug.sh
done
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

Fresh-sandbox mode writes parent `samples.csv` and `summary.csv` in the same
format, plus per-iteration logs under `children/iter-*/` and a `child-runs.txt`
index.

## Interpretation

Cloud Hypervisor and Kata are conventional hotplug baselines:

- Cloud Hypervisor exercises VMM resize plus guest CPU online.
- Kata exercises container-runtime update plus the selected sandbox VM backend's
  CPU resize path.
- HyperFlux exercises Fluxion's vCPU lifecycle mechanism directly. Compare it
  to CH/Kata as a timescale gap, but interpret the `add`/`remove`
  rows as schedule/deschedule, not ACPI CPU online/offline.

Related:

- `bench/park-wake/` records the older standalone park/wake benchmark sketch.
