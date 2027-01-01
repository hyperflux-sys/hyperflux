# Reproducing the benchmarks

This guide takes you from a fresh checkout to benchmark results. Each benchmark
has its own README with all options and output fields; this page covers what they
share and where to start.

1. [Check the machine](#1-check-the-machine)
2. [Build](#2-build)
3. [Run a smoke test](#3-run-a-smoke-test)
4. [Get the inputs](#4-get-the-inputs)
5. [Tune the host](#5-tune-the-host)
6. [Run the benchmarks](#6-run-the-benchmarks)
7. [Report results](#7-report-results)

Run every command from the repository root.

## 1. Check the machine

You need an x86-64 Linux host with KVM that you can reconfigure and reboot. The
benchmarks load a kernel module, create network interfaces and occupy whole
cores, so run nothing else on it. A nested VM is not suitable.

| Need | Details |
| --- | --- |
| CPU | Intel, with the TSC readable by guests without a VM exit. `hyperflux/scripts/check-rdtsc-exiting.sh` tests this; it builds and boots a small VM. |
| Clock | Linux trusts the TSC: `cat /sys/devices/system/clocksource/clocksource0/available_clocksource` lists `tsc`. Fluxion does not start otherwise. |
| Cores | Most colocation benchmarks use CPUs 0-2 for Fluxion and helpers, 3-10 for VMs and 11 up for load generators. `eval/resource-efficiency` and `eval/core-transfer-colocation` assume 32 physical cores in two NUMA nodes. |
| OS | Developed on Ubuntu 24.04 with kernel 6.8 and its headers |
| Access | Read/write access to `/dev/kvm`, and `sudo` without a password prompt for anything that uses kFlux or external networking |
| Disk | A local filesystem for results. Network filesystems slow the load generators down. |

Check your layout with `lscpu -e`. If CPUs 0-10 are not on separate physical
cores of one NUMA node, change the core lists that the benchmark's README
describes. Otherwise sibling threads share cores and the numbers mean little.

```bash
just setup                # lists what is missing
just setup install        # Ubuntu or Debian: installs it
sudo apt-get install jq   # used by the startup benchmarks
```

## 2. Build

```bash
just build host           # Fluxion, hf-ctl and the guest programs
just build kflux          # the kernel module, for the running kernel
just build fluxion-dpdk   # Fluxion with external networking; fetches DPDK
```

Most launchers also build what they need. Build first anyway, so that errors
show up before a long run.

## 3. Run a smoke test

This runs two VMs that exchange traffic through Fluxion. It needs no root access
and no kernel module:

```bash
just bench packet
```

Next, check the full path with kFlux. This loads the module, starts Fluxion,
boots 20 VMs and cleans up:

```bash
ITERATIONS=20 bench/vm-startup/run.sh
```

Finally, run one short colocation point. It adds external networking and needs
the [TPC-H data](#tpc-h-data):

```bash
eval/colocation-sweep/run.sh --case memcached-tpch --memcached-rates 10000 --measure 5
```

Add `--dry-run` to see the generated configuration without running anything. Not
every launcher has this option; check its `--help`.

## 4. Get the inputs

Fetch only what the benchmarks you want need.

### TPC-H data

Benchmarks that use TPC-H need its data generator, which is not included here:

```bash
git clone https://github.com/gregrahn/tpch-kit.git third_party/tpch-kit
git -C third_party/tpch-kit checkout 852ad0a5ee31ebefeed884cea4188781dd9613a3
eval/tpch/scripts/gen-dataset.sh --sf 0.1     # colocation benchmarks
eval/tpch/scripts/gen-dataset.sh --sf 0.01    # bench/*-tpch
```

### Firecracker and Cloud Hypervisor

The runners build both, and a guest kernel, the first time they need them. Cloud
Hypervisor is built from its submodule:

```bash
bench/fc-memcached/install-deps.sh --install
eval/memcached/scripts/install-deps.sh --install
git submodule update --init deps/cloud-hypervisor
```

By default Firecracker is built from its latest source. Set
`FIRECRACKER_GIT_REF` to a tag or commit to keep the version fixed between runs
([details](../bench/firecracker-assets/README.md)).

### Other systems

```bash
git submodule update --init deps/dandelion deps/hyperlight deps/nanvix deps/unikraft
# These install to /opt.
just bench install-cloud-hypervisor                           # CPU hotplug
just bench install-kata                                       # Kata benchmarks
INSTALL_KATA_GO=0 INSTALL_KATA_RS=1 just bench install-kata   # Kata with DragonBall
```

## 5. Tune the host

`scripts/perf-prep.sh` fixes the CPU frequency, turns off turbo, NUMA balancing
and transparent huge pages, and moves interrupts away from the measurement cores.

```bash
scripts/perf-prep.sh check
sudo scripts/perf-prep.sh prepare --cores 0-15,32-47 --housekeeping-cores 16-31,48-63
# ... run benchmarks ...
sudo scripts/perf-prep.sh restore
```

The core lists above are the defaults and fit a machine with two 16-core NUMA
nodes. Give your own: the first list is the node the VMs run on, the second is
everything else. `check` changes nothing and lists what differs from the
recommended state, including kernel boot options you have to set yourself.

## 6. Run the benchmarks

Times are the minimum set by the default run lengths. Setup, builds and failed
runs add to them.

"kFlux" means the module must build and load, which needs `sudo`. "Packet" means
external networking: DPDK and a pair of virtual interfaces that the launcher
creates and removes.

### Starting VMs

| Question | Command | Needs |
| --- | --- | --- |
| How long does a cold start take? | [`bench/vm-startup/run.sh`](../bench/vm-startup/README.md) | kFlux |
| How long from a pool of prepared VMs? | [`bench/vm-warm-startup/run.sh`](../bench/vm-warm-startup/README.md) | kFlux |
| How does it compare with other systems? | [`make -C eval/cold-start run`](../eval/cold-start/README.md), [`make -C eval/warm-start run`](../eval/warm-start/README.md) | kFlux, other systems |
| What if 5,000 VMs start at once? | [`eval/burst-startup/run.sh`](../eval/burst-startup/README.md) | kFlux |
| How much memory does a small VM use? | [`make -C eval/mem-overhead run`](../eval/mem-overhead/README.md) | Other systems |

For the comparisons, `--targets` selects systems. Run
`make -C eval/cold-start list` to see them.

### Moving cores

| Question | Command | Needs |
| --- | --- | --- |
| How long does it take to remove and add a core? | [`just bench core-realloc`](../bench/core-realloc/README.md) | kFlux |
| How long does it take to move one between VMs? | [`just bench core-transfer`](../bench/core-realloc/cross-vm.md) | kFlux |
| How long does CPU hotplug take? | `just bench hotplug-cloud-hypervisor`, `just bench hotplug-kata` | Cloud Hypervisor or Kata |
| How long does a move take under load? | [`bench/mini-colocation/core-transfer.sh`](../eval/core-transfer-colocation/README.md) | kFlux, Packet |

### Sharing cores between workloads

A latency-critical VM shares a pool of cores with a best-effort VM.

| Question | Command | Needs | At least |
| --- | --- | --- | --- |
| How do the latency-critical programs behave alone? | [`eval/alone-measure/run.sh`](../eval/alone-measure/README.md) | kFlux, Packet, TPC-H | 1 hour |
| How do they behave with a best-effort VM? | [`eval/colocation-sweep/run.sh`](../eval/colocation-sweep/README.md) | kFlux, Packet, TPC-H | 30 minutes |
| How does that compare with Firecracker and Cloud Hypervisor? | [`eval/multi-runtime/run.sh`](../eval/multi-runtime/README.md) | kFlux, Packet, both systems | 2 hours |
| What happens when load jumps? | [`eval/bursty/run.sh`](../eval/bursty/README.md) | kFlux, Packet, both systems | 15 minutes |
| What about two of each kind of VM? | [`eval/colocation-2x2/run.sh`](../eval/colocation-2x2/README.md) | kFlux, Packet, TPC-H | 3 minutes |
| Can idle waiting time be lent to another VM? | [`eval/resource-efficiency/run.py`](../eval/resource-efficiency/README.md) | kFlux | See its README |

[`bench/mini-colocation/run.sh`](../bench/mini-colocation/README.md) runs any
single pair. The other launchers use it.

### Allocation policy settings

| Question | Command | Needs | At least |
| --- | --- | --- | --- |
| Do the settings matter under steady load? | [`eval/policy-sensitivity/run.sh`](../eval/policy-sensitivity/README.md) | kFlux, Packet, TPC-H | 2 hours |
| Do they matter when load changes? | [`eval/policy-transient/run.sh`](../eval/policy-transient/README.md) | kFlux, Packet, TPC-H | See its README |

### Threads, networking and single programs

| Question | Command | Needs |
| --- | --- | --- |
| How fast is thread creation in FluxOS? | [`bench/thread-spawn/hyperflux/run.sh`](../bench/thread-spawn/hyperflux/README.md) | kFlux |
| How fast are pthreads, Go and Tokio? | [`bench/thread-spawn/run.sh`](../bench/thread-spawn/README.md) | Docker, QEMU or Firecracker, depending on `--environment` |
| What does it cost when threads take turns on a vCPU? | [`bench/time-slice/run.py`](../bench/time-slice/README.md) | KVM only |
| What do FluxOS allocation, spawn and wakeup cost as vCPUs are added? | [`bench/fluxos-contention/run.sh`](../bench/fluxos-contention/README.md) | KVM only |
| Why is reading files slower in a VM than on Linux? | [`bench/file-read/run.py`](../bench/file-read/README.md) | KVM only |
| How much do results depend on where the linker places FluxOS? | [`bench/layout-sensitivity/run.sh`](../bench/layout-sensitivity/README.md) | kFlux, Packet |
| How fast is VM-to-VM networking? | [`just bench packet local full`](../eval/packet-net/README.md) | Nothing extra |
| How fast is networking to the host? | `just bench packet af-packet` | Packet |
| How does one program behave on one system? | [`bench/`](../bench/README.md#single-programs) | See its README |

### Load generators on a second machine

By default, load generators run on the same host as the VMs. To put them on a
second machine, connect the two with Mellanox/NVIDIA mlx5 network cards and
follow [the testbed guide](../eval/common/testbeds/README.md).

## 7. Report results

Launchers write to a new timestamped directory, under `results/` or the
experiment's own `results/`, with the settings used. Keep the whole directory:
the summaries can be rebuilt from it.

One pass shows only that the benchmark works. For numbers you intend to compare
or publish:

- **Repeat the whole run.** `--campaign` on `eval/multi-runtime`, `eval/bursty`
  and `eval/colocation-sweep` does this with fresh VMs and a shuffled order
  ([guide](../eval/common/REPETITIONS.md)).
- **Keep the actuation the same.** Use kFlux. The `affinity` fallback measures a
  different mechanism.
- **Check that the load was delivered.** Compare offered and achieved load before
  you read latency, most of all near saturation.
- **Keep failed runs**, and say how many there were.
- **Describe the machine:** CPU model, kernel, HyperFlux commit, core placement
  and the `perf-prep.sh` report.

## If something goes wrong

| Symptom | What to do |
| --- | --- |
| Cannot open `/dev/kvm` | Add yourself to the group that owns it, then log in again. |
| `just` says "Modules are currently unstable" | It is older than 1.31. Run `cargo install just --locked`. |
| kFlux fails to load after a kernel update | Run `just build kflux` again. It rebuilds for the running kernel. |
| A launcher refuses to start because Fluxion is already running | Stop the old daemon, or wait for the other benchmark to finish. |
| An interrupted run left kFlux loaded | Stop Fluxion, then run `sudo rmmod kflux`. |
| An interrupted run left network interfaces behind | List them with `ip link`. HyperFlux names end in `-host`, such as `hf-col-host`; Firecracker and Cloud Hypervisor names start with `fc` and `ch`. Delete each with `sudo ip link delete NAME`. |
