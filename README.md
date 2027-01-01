<div align="center">

<img src="docs/assets/logo.svg" alt="" width="128" height="128">

# HyperFlux

**Lightweight VMs that share CPU cores in microseconds**

[![CI](https://github.com/hyperflux-sys/hyperflux/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hyperflux-sys/hyperflux/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-e11d48)](#license)
[![Platform: Linux x86-64 with KVM](https://img.shields.io/badge/platform-Linux%20x86--64%20%C2%B7%20KVM-57606a)](#requirements)
[![Guests: Rust](https://img.shields.io/badge/guests-Rust-f97316)](#writing-a-guest-program)

[Quick start](#quick-start) ·
[Demo](#see-it-run) ·
[How it works](#how-it-works) ·
[Benchmarks](#benchmarks) ·
[Documentation](#documentation)

</div>

Stop reserving cores for peak load. HyperFlux moves CPU cores between running VMs in
tens of microseconds, so they go where the work is.

- **Fast under load.** [Up to 10x lower p99 latency](https://arxiv.org/abs/2608.12633)
  than Firecracker or Cloud Hypervisor on the same cores.
- **Automatic.** HyperFlux spots waiting work and adds cores, even if it has to take
  them from a busy background VM.
- **Zero cores when idle.** A VM can give up every core and wake when a packet arrives.
- **Tiny, yet multicore.** 3.2 MB of memory per VM and a 1.4 ms cold start.
- **Isolated by hardware.** Every workload runs in its own KVM virtual machine.

<div align="center">

**Ultralight&nbsp;footprint. Multicore&nbsp;performance. Microsecond&nbsp;elasticity.**

| Feature | <img src="docs/assets/logo.svg" alt="" width="13" height="13">&nbsp;HyperFlux | Hyperlight | Firecracker | Cloud Hypervisor |
| :--- | :---: | :---: | :---: | :---: |
| Memory per VM | **3.2 MB** | 3.6 MB | 50.5 MB | 52.9 MB |
| Cold start | **1.37 ms** | 4.64 ms | 293 ms | 369 ms |
| Multicore | ✅ | — | ✅ | ✅ |
| Dynamic cores | ✅ | — | — | ✅ |
| Core resize time | **Tens&nbsp;of&nbsp;µs**&nbsp;under&nbsp;load | — | — | 100–200 ms |

Each system ran [Hello World](eval/cold-start/README.md) in its native guest format.<br>
HyperFlux cold start was 1.37 ms with one vCPU and 1.85 ms with eight.

</div>

> [!NOTE]
> HyperFlux is under active development. Interfaces and configuration can change.

## See it run

### Cores follow the load

[![Video: hf-cmon shows cores moving between four VMs as the load changes](demo/hf-cmon.jpg)](https://vimeo.com/1258284375)

Four VMs share 11 cores while the load on two of them changes. Click the picture to
watch the video, or [run the demo](demo/README.md) yourself.

### Every tool of an agent in its own VM

Code search, code definitions and JSON queries each run in a VM that has no core until
an agent calls it. Then it gets up to eight, and gives them back when the answer is out.
[Run the demo](demo/agent-tools/README.md) with your own agent.

## How it works

```mermaid
flowchart LR
    ctl["hf-ctl<br/>hf-cmon"] -->|control<br/>socket| fluxion
    subgraph host["Linux host"]
        fluxion["<b>Fluxion</b><br/>creates VMs<br/>assigns cores<br/>routes packets"]
        kflux["<b>kFlux</b><br/>kernel module"]
        vm1["<b>VM</b><br/>your program<br/>+ FluxOS"]
        vm2["<b>VM</b><br/>your program<br/>+ FluxOS"]
        fluxion -->|core<br/>assignments| kflux
        kflux -->|runs vCPUs| vm1
        kflux -->|runs vCPUs| vm2
    end
```

A virtual CPU is an ordinary host thread. Giving a VM another core means placing
one of its waiting vCPU threads on that core. The guest runtime cooperates: it moves
its own threads off a vCPU before the host takes the core away.

Fluxion can assign cores in two ways. The **kFlux** module is the fast path and
the one the benchmarks use. The **affinity** fallback uses `sched_setaffinity`;
it is slower but needs no kernel module.

Guest programs are Rust programs linked with FluxOS. They can use Rust's standard
library and many packages from crates.io, or be `no_std`. HyperFlux does not run Linux
binaries or container images.

## Requirements

- An x86-64 Linux host with KVM, and read/write access to `/dev/kvm`
- [rustup](https://rustup.rs); the repository selects the Rust toolchain
- [just](https://github.com/casey/just) 1.31 or newer: `cargo install just --locked`.
  Ubuntu 24.04 packages an older one.
- A C toolchain, and kernel headers if you build kFlux

Development and testing use Ubuntu 24.04 with kernel 6.8 on Intel Xeon. Other
systems may work but have not been tested.

## Quick start

This runs one VM with the affinity fallback. It needs no root access and no
kernel module.

```bash
just setup         # lists anything missing
just build host    # builds the host programs and the example guests
```

`just setup install` installs missing packages on Ubuntu and Debian.

Start the daemon:

```bash
hyperflux/target/release/fluxion --socket /tmp/fluxion.sock \
  --allowed-cores 0-7 --actuation-backend affinity
```

Fluxion uses two of the cores you allow, one of them busy-polling, and gives the
rest to VMs.

In another terminal, start a VM and read its output:

```bash
ctl="hyperflux/target/release/hf-ctl --socket /tmp/fluxion.sock"
$ctl run --config configs/hyperflux/single-vm.toml
$ctl serial-output --name example    # the guest's output ends with "many_threads final counter: 320"
$ctl list                            # the VM has stopped, because its program has ended
$ctl destroy --name example
```

To watch the cores move between VMs, build and start the monitor:

```bash
cargo build --release --manifest-path toolings/Cargo.toml
toolings/target/release/hf-cmon --socket /tmp/fluxion.sock
```

With a second machine to send load, [`demo/`](demo/README.md) shows how four VMs
share the cores while their load changes.

Stop the daemon with Ctrl-C.

### With kFlux

```bash
just build kflux
sudo insmod hyperflux/kflux/kflux.ko
sudo hyperflux/target/release/fluxion --socket /tmp/fluxion.sock \
  --allowed-cores 0-7 --actuation-backend kflux
```

Use `hf-ctl` as before. After you stop Fluxion, remove the module with
`sudo rmmod kflux`.

> [!WARNING]
> Loading kFlux replaces the host's CPU idle handling until you remove it, so use a
> machine you can reboot.

### Before running on a shared machine

- Only root and the user who started Fluxion can use its control socket. To let
  others in, start Fluxion with `--socket-group` and a group name or number. Name
  a group you trust with the daemon's account: a client can create and destroy
  VMs and give them host directories, with the daemon's privileges.
- Do not load a kFlux module built with `TEST_MODE=1`. It skips the module's
  privilege checks.

## Writing a guest program

Start from an example in
[`hyperflux/hyperflux-guest-apps/examples`](hyperflux/hyperflux-guest-apps/examples);
its [guide](hyperflux/hyperflux-guest-apps/AGENTS.md) explains how to add one. For a
program that uses Rust's standard library, start from
[`hyperflux/apps/agent-tools`](hyperflux/apps/agent-tools) and read
[how the library works on FluxOS](hyperflux/fluxos-std/AGENTS.md).
[`configs/hyperflux`](configs/hyperflux) has VM configurations, including ones
with networking.

## Benchmarks

[docs/reproducing.md](docs/reproducing.md) explains how to prepare a machine and
run each benchmark, including the comparisons with Firecracker, Cloud Hypervisor
and other systems.

## Tests

```bash
just test
```

This needs `/dev/kvm` and the sources of Rust's standard library (`rustup component
add rust-src`), but not root or kFlux. `just --list test` shows the suites for single
components, such as `just test fluxion`. `just test live` also tests kFlux: it loads a
test build of the module and needs `sudo`.

## Documentation

- [Reproducing the benchmarks](docs/reproducing.md)
- [Packet networking](hyperflux/fluxion/docs/packet.md)
- [Telemetry format](docs/reference/telemetry-format.md) and
  [transfer telemetry](docs/reference/runtime-transfer-telemetry.md)
- [Colocation scenario files](docs/reference/scenarios-schema.md)
- Each component's `AGENTS.md` describes its design rules. They are written for
  people as well as coding agents.

## Repository layout

| Path | Component |
| --- | --- |
| [`hyperflux/fluxion`](hyperflux/fluxion) | Fluxion, the host daemon. It creates VMs, assigns cores and routes packets. |
| [`hyperflux/hyperflux-vmm`](hyperflux/hyperflux-vmm) | The KVM virtual machine monitor, a library used by Fluxion. |
| [`hyperflux/hyperflux-fluxos`](hyperflux/hyperflux-fluxos) | FluxOS, the guest runtime: threads, memory allocation and TCP/IP. |
| [`hyperflux/fluxos-std`](hyperflux/fluxos-std) | Rust's standard library for FluxOS. |
| [`hyperflux/kflux`](hyperflux/kflux) | kFlux, a Linux kernel module that assigns cores through shared memory. |
| [`hyperflux/hf-ctl`](hyperflux/hf-ctl) | The command-line client for Fluxion. |
| [`toolings/hf-cmon`](toolings/README.md#hf-cmon) | A live view, like htop, of how VMs share the cores. |
| [`hyperflux/hyperflux-common`](hyperflux/hyperflux-common) | Types and memory layout shared by host and guest. |
| [`hyperflux/apps`](hyperflux/apps) | Memcached-compatible server, web server, video encoder and tools for agents. |
| [`hyperflux/hyperflux-guest-apps`](hyperflux/hyperflux-guest-apps) | Example guests and test programs. |
| [`bench`](bench/README.md), [`eval`](eval/README.md) | Benchmarks. |

## License

HyperFlux is licensed under the [Apache License 2.0](LICENSE), except the kFlux
kernel module in `hyperflux/kflux/`, which is licensed under the
[GNU General Public License, version 2](hyperflux/kflux/LICENSE).
[THIRD_PARTY.md](THIRD_PARTY.md) lists code from other projects.
