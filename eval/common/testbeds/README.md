# Experiment Testbeds

A testbed says where the load generators run relative to the system under
test. Every networked harness reads the same selector, `HF_TESTBED`, through
[`scripts/testbed.sh`](../../../scripts/testbed.sh):

- `same-host` (default): on the same host as the VMs. This is the historical
  path. It needs no profile and is unchanged, so earlier results stay
  reproducible with the commands recorded beside them.
- `<name>`, or a path to an `.env`: on the client host named by the profile,
  across one physical mlx5 link.

| Harness | Two-host setup |
| --- | --- |
| `bench/memcached-hyperflux` | Fluxion on the server's mlx5 port (DPDK PCI PMD); driver on the client |
| `bench/{fc,ch}-{memcached,x264}`, `bench/fc-{webserver,tpch}` | Each run's TAP joins a server bridge on that port; driver on the client |
| `scripts/run-colocation-scenario.sh` and the experiments that call it | Fluxion on the port; `colocation-runner` on the client |
| `eval/resource-efficiency/run.py` (also `--testbed`) | Fluxion on the port; the peer is the native `peer-host` on the client |

Orchestrators such as `eval/bursty/run.sh` and `eval/multi-runtime/run.sh` need
no option, because the runners they start inherit `HF_TESTBED`. Other runners
(`bench/hyperflux-*`, `bench/*-linux`, `bench/fc-memcached/run-two-vm.sh`,
calibration scripts) remain same-host.

```
client (A)                                       server (B), runs every harness
+-------------------------------------+          +----------------------------------------+
| colocation-runner, drivers,         |  mlx5    | HyperFlux: Fluxion (DPDK mlx5 PMD)     |
|  or peer-host (over SSH)            |  link    |   + kFlux, FluxOS VMs 10.77.0.x        |
|  10.77.0.1/24       (HyperFlux)     |<========>| FC/CH: VMs on TAPs in bridge hfbr0,    |
|  172.31.25x.1/30    (FC/CH)         |          |   guests 172.31.25x.2                  |
|  on the client NIC                  |          |   (no experiment address here)         |
|                                     |  other   |                                        |
|  Fluxion socket (ssh -R) -----------+----------+-> /tmp/.../fluxion.sock                |
|  clock probes ----------------------+-network--+-> tsc-sync serve                       |
+-------------------------------------+          +----------------------------------------+
```

## Requirements

- Both hosts see this checkout, and every output directory, at the same path
  through a shared mount, and run the same distribution: the client runs
  binaries the server built.
- The server can `ssh` to the client without a password.
- The server's experiment port is an **Ethernet** mlx5 function bound to
  `mlx5_core`, with rdma-core loaded (`mlx5_ib`, `ib_uverbs`).
- The two ports share one Ethernet segment that carries nothing else during
  runs. Neither carries a default route or your SSH session.
- The Firecracker and Cloud Hypervisor runners open `/dev/kvm` as the invoking
  user, as on one host.

## Setup

1. **Profile.** [`chameleon.env`](chameleon.env) is the profile the setup was
   tested with. Another lab profile describes a host pair that cannot
   run yet: its server has no Ethernet mlx5 port. For other machines, run
   `scripts/testbed-host.sh inspect` on each host, copy
   [`template.env`](template.env) to `<name>.env` and fill it in. Nothing else
   names a host, NIC or CPU of a testbed.
2. **Build**, on the server: `just build-fluxion-dpdk-mlx5`. Resource efficiency
   needs [more](../../resource-efficiency/README.md#two-host-testbed); the other
   launchers build what is missing.
3. **Prove the Packet path** on a new link with the mlx5 live test
   ([Packet guide](../../../hyperflux/fluxion/docs/packet.md)), before step 4
   or after a `restore`, since it manages the client address itself:

   ```bash
   HF_PACKET_DPDK_PCI_ADDR=<server pci> HF_PACKET_REMOTE_PEER=<client> \
     HF_PACKET_REMOTE_IFACE=<client iface> just test-packet-mlx5-smoke
   ```
4. **Prepare both hosts** with
   [`scripts/testbed-host.sh`](../../../scripts/testbed-host.sh), which picks
   the server or client part by hostname:

   ```bash
   export HF_TESTBED=chameleon
   scripts/testbed-host.sh install   # once per machine: boot-time CPU isolation; then reboot
   scripts/testbed-host.sh apply     # after every boot
   scripts/testbed-host.sh check     # print what is missing; changes nothing
   scripts/testbed-host.sh restore   # undo apply; uninstall undoes install
   ```
5. **Run** on the server, from the repository root, as on a single host:

   ```bash
   HF_TESTBED=chameleon scripts/run-colocation-scenario.sh memcached-short
   HF_TESTBED=chameleon eval/multi-runtime/run.sh
   HF_TESTBED=chameleon python3 eval/resource-efficiency/run.py --config dynamic
   ```

Harnesses check the preparation and name the step to fix, but never change the
host themselves. `check` prints plain commands, so you can also run them by
hand. Record what you ran, and the kernel command line, in the experiment's
`notes.md`.

## Profile keys

| Key | Default | Meaning |
| --- | --- | --- |
| `TESTBED_NAME`, `TESTBED_TOPOLOGY=two-host` | required | Identity |
| `TESTBED_SERVER_HOST` | required | Short hostname that must run the harness |
| `TESTBED_SERVER_DPDK_PCI` | required | Server's Ethernet mlx5 PCI function |
| `TESTBED_SERVER_DPDK_MTU` | 1500 | Must equal the client interface MTU |
| `TESTBED_SERVER_HUGEPAGES` | 128 | Free 2 MiB pages HyperFlux needs |
| `TESTBED_SERVER_BRIDGE` | empty | Bridge for the FC/CH TAPs; they need one |
| `TESTBED_SERVER_CPUS` | empty | [Server CPU numbering](#server-cpu-numbering) |
| `TESTBED_SERVER_CORES`, `TESTBED_{SERVER,CLIENT}_HOUSEKEEPING_CORES` | empty | CPU sets for [tuning](#cpu-tuning) |
| `TESTBED_CLIENT_SSH` | required | SSH destination of the client |
| `TESTBED_CLIENT_HOST` | from `TESTBED_CLIENT_SSH` | Client's short hostname, when the destination is an IP or alias |
| `TESTBED_CLIENT_IFACE` | required | Client netdev cabled to the server port |
| `TESTBED_CLIENT_CORES` | required | Load-generator CPUs; `HF_TESTBED_CLIENT_CORES` overrides them per run |
| `TESTBED_CLOCK_BIND` | required | Server `ip:port` for `tsc-sync serve`, off the experiment link |
| `TESTBED_CLOCK_CORE` | empty | Server housekeeping CPU for the responder |
| `TESTBED_CLOCK_MAX_ERROR_US` | 50 | Runs whose clock error bound exceeds this fail |

Every other experiment knob keeps its meaning, except that those that only
place load generators (`DRIVER_AFFINITY_CORES`, `HOST_AFFINITY_CORES`,
`BURSTY_*DRIVER_CORES`) give way to `TESTBED_CLIENT_CORES`.

## What host preparation does

| `apply`, once per boot | Client | Server |
| --- | --- | --- |
| Experiment interface taken from systemd-networkd, so its restarts change nothing | yes | yes |
| Link up, MTU from the profile; checksum, segmentation and receive offloads off | yes | yes |
| Interrupt coalescing off | yes | yes |
| Experiment addresses added | yes | no |
| Bridge holding the port (FC/CH), hugepages (HyperFlux) | no | yes |
| `scripts/perf-prep.sh`: performance governor, turbo off, IRQs and kernel threads on housekeeping CPUs, noisy services stopped | yes | yes |

Existing addresses stay. The tool refuses an interface that carries the default
route or your SSH session, and a subnet that overlaps another route.

**Interrupt coalescing** delays packets: the ConnectX-4 Lx defaults on Chameleon
wait 3 µs or 32 frames on receive and 16 µs on send, and adaptive moderation
waits a load-dependent time. Runs refuse to start while it is on. On the server
it matters only to FC/CH; Fluxion polls the port.

**Experiment addresses** are private and the same on every testbed
(`TESTBED_HOST_CIDRS` in `scripts/testbed.sh`), so guests keep the configuration
they have on one host. Only the client gets them, and the preflights refuse a
server address inside one of the subnets.

| Subnet | Runner (host address `.1`) |
| --- | --- |
| 10.77.0.0/24 | HyperFlux guests |
| 172.31.250.0/30 | `fc-memcached` |
| 172.31.251.0/30 | `fc-webserver` |
| 172.31.252.0/30 | `ch-memcached`, mini-colocation `ch-static` LC, `fc-tpch` |
| 172.31.253.0/30 | `fc-x264` |
| 172.31.254.0/30 | `ch-x264`, mini-colocation `ch-static` BE |

### CPU tuning

The profile splits each host into measurement CPUs (VMs and Fluxion, or the
load generators) and housekeeping CPUs (IRQs, the clock responder, helpers).
Keep the measurement set on the NIC's NUMA node.

`install` isolates the measurement CPUs at boot, through a GRUB drop-in and a
systemd `CPUAffinity` that starts every service and login on the housekeeping
CPUs. It refuses when another GRUB file already isolates CPUs. The scheduler
still balances the isolated CPUs, because FC/CH pin a VM's threads to a CPU set
and let Linux spread them. With `isolcpus`' `domain` flag the scheduler would
leave all of a VM's threads on one CPU.

On a shared host, agree on a GRUB change and reboot with its other users first.

### Server CPU numbering

Runners name server CPUs by number, such as Fluxion's first 14 or
`FC_CORES=0-7`. Where those are a poor choice, for example because low CPU
numbers alternate between sockets, list the CPUs they should stand for in
`TESTBED_SERVER_CPUS`: harness CPU *n* is then its *n*-th entry, counted from 0.
Without the key, CPU *n* is CPU *n*.

This covers defaults and the values you or an orchestrator set, so give server
core knobs in harness numbers. Metadata records the resulting CPUs. Helper
and load-generator knobs (`COLOCATION_HOST_CORES`, `HOST_AFFINITY_CORES`,
`DRIVER_AFFINITY_CORES`) are not renumbered. On two hosts,
`COLOCATION_HOST_CORES` defaults to the server's housekeeping CPUs.

## Clock mapping

Guests and Fluxion stamp the server's TSC; load generators stamp the client's.
Where an experiment compares the two, the client tool maps its stamps into the
server's domain before writing them, using
[`eval/common/tsc-sync`](../tsc-sync/src/lib.rs). It probes the server before and
after the measured work and fits a line through both probes. Half the smallest
round trip bounds the offset error. That bound applies only to comparisons
across the two clocks; intervals within one clock are exact.

- **`colocation-runner`** maps metric emit times, client-stamped `submit_tsc`,
  phase windows and the manifest `start_tsc`. `raw/client-clock.json` records
  the map, its bound, and the driver-private files left in the client's domain
  (`memcached/`, `tpch-lc/`, `x264/`). Map those with
  [`client_clock.py`](../client_clock.py), as `eval/bursty/derive.py` does.
- **`peer-host`** maps every stamp it prints, and records the map in the trial's
  `peer-clock.json`.
- **`memcached-hyperflux` and FC/CH** drivers need no map: they use intervals
  within one clock.

Put `TESTBED_CLOCK_BIND` on the fastest network other than the experiment link.
To check it before a campaign:

```bash
cargo build --release --manifest-path eval/common/tsc-sync/Cargo.toml
# server
taskset -c <clock core> eval/common/tsc-sync/target/release/tsc-sync serve --bind <ip:port>
# client, with the server's frequency from `hf-ctl tsc-freq`
eval/common/tsc-sync/target/release/tsc-sync probe --server <ip:port> --tsc-freq-hz <hz>
```

`rate_ratio` should be within a few ppm of 1; `max_error_ns` is the bound runs
will carry.

## Chameleon

[`scripts/chameleon.py`](../../../scripts/chameleon.py) reserves and launches
two bare-metal nodes on [Chameleon](https://chameleoncloud.org). SSH uses each
node's first NIC (`sharednet1`); the second is on a private VLAN for experiment
traffic. The client is reached through the server, which has the public IP.

Set up once, on the machine that runs the script:

```bash
python3 -m venv ~/.venvs/chameleon
~/.venvs/chameleon/bin/pip install chameleon-ccauth openstacksdk
source ~/.venvs/chameleon/bin/activate
ccauth login --no-vendordata --auth-url https://chi.uc.chameleoncloud.org:5000/v3   # open the printed link
ccauth discover-projects                                          # prints the project ID
ccauth clouds-yaml --all-sites --project-id <id> --output ~/.config/openstack/clouds.yaml
```

Then, with that environment active:

```bash
scripts/chameleon.py up --days 2       # reserve, launch, wait for SSH; safe to rerun
scripts/chameleon.py status            # time left, and SSH config for ~/.ssh/config
scripts/chameleon.py extend --days 1
scripts/chameleon.py down              # delete everything
```

`--help` lists the rest, such as later start times and node types. A lease lasts
at most 7 days. **The nodes and their disks are erased when it ends**, so copy
results off first. Only CHI@UC with the default node type has been tried.

### Preparing the nodes

Once per lease, as `cc`. *Both* means on each node.

1. Packages (*both*), plus `nfs-kernel-server` on the server and `nfs-common`
   on the client:

   ```bash
   sudo apt-get install -y build-essential clang pkg-config git meson ninja-build \
     python3-pyelftools python3-numpy libnuma-dev libbsd-dev "linux-headers-$(uname -r)" \
     "linux-tools-$(uname -r)" rdma-core libibverbs-dev ibverbs-providers ethtool jq rsync
   ```

   On the server, also install `rustup` (`just bootstrap-install` then adds
   the toolchain and `x86_64-unknown-none` target pinned in
   `rust-toolchain.toml`), `just` (`cargo install --locked just`; Ubuntu's is too old), and, for
   the baselines, `bench/fc-memcached/install-deps.sh --install`.
2. Names and firewall (*both*). The `sharednet1` addresses are on `eno1np0` and
   change with every lease:

   ```bash
   printf '%s hyperflux-server\n%s hyperflux-client\n' <server-ip> <client-ip> | sudo tee -a /etc/hosts
   sudo firewall-cmd --permanent --zone=trusted --add-source=<other-node-ip>/32
   sudo firewall-cmd --permanent --zone=trusted --add-interface=eno2np1
   sudo firewall-cmd --reload
   ```
3. Server to client SSH. Create a key on the server, append its `.pub` to the
   client's `~/.ssh/authorized_keys`, and run `ssh hyperflux-client true` once.
4. Checkout. Copy this checkout to `/home/cc/hyperflux` on the server, without
   `results/` and `target/`, and run
   `git submodule update --init hyperflux/deps/dpdk` there. Also copy the inputs
   Git ignores: `eval/tpch/dataset/sf-0.01` and `sf-0.1`; for the baselines,
   `bench/firecracker-assets/bin/`, `bench/firecracker-assets/vmlinux*` and
   `deps/cloud-hypervisor/target/release/{cloud-hypervisor,vhost_user_net}`.
5. Shared checkout, at the same path on the client:

   ```bash
   # server
   echo '/home/cc/hyperflux hyperflux-client(rw,sync,no_subtree_check,no_root_squash)' | sudo tee -a /etc/exports
   sudo systemctl enable --now nfs-server && sudo exportfs -ra
   # client
   mkdir -p ~/hyperflux
   echo 'hyperflux-server:/home/cc/hyperflux /home/cc/hyperflux nfs4 rw,hard,noatime,_netdev 0 0' | sudo tee -a /etc/fstab
   sudo systemctl daemon-reload && sudo mount ~/hyperflux
   ```
6. [Setup](#setup), steps 2 to 4. For the Packet test, use
   `HF_PACKET_DPDK_PCI_ADDR=0000:19:00.1`,
   `HF_PACKET_REMOTE_PEER=hyperflux-client` and
   `HF_PACKET_REMOTE_IFACE=eno2np1`, and add `HF_PACKET_MANAGE_HUGEPAGES=1` and
   `HF_PACKET_ALLOW_CONFIGURED_PCI=1`, because Chameleon leaves an address on
   the server port.

## Troubleshooting

- `has no network interface`: the NIC failed or its driver did not bind; see
  `dmesg`.
- `no tsc-sync replies`: a firewall blocks the clock port, or
  `TESTBED_CLOCK_BIND` names an address the client cannot reach.
- `rate ratio ... is implausible`: the endpoint is not the server, or a TSC is
  not invariant (`constant_tsc nonstop_tsc` in `/proc/cpuinfo`).
- No guest replies: check `ip route get <guest ip>` on the client and, for
  FC/CH, that the TAP is in the bridge (`bridge link`).
- After an aborted run, check the client for a leftover driver; it runs until
  its configured duration ends or its connection fails.
- Two-host runs are marked by `testbed_*` keys in the run metadata and a
  `testbed` entry in the manifest. The manifest's `host_topology`, `kernel` and
  `kflux` fields describe the client there; the server's facts are in
  `colocation-metadata.env`.
