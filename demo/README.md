# Demo: cores follow the load

Four VMs share the cores of one machine. A second machine keeps changing the load
on two of them, and [`hf-cmon`](../toolings/README.md#hf-cmon) shows how Fluxion
moves cores to where the work is, thousands of times per second.

[![Video: hf-cmon shows cores moving between four VMs as the load changes](hf-cmon.jpg)](https://vimeo.com/1258284375)

Click the picture to watch the video (76 seconds).

In [another demo](agent-tools/README.md), an AI agent calls tools that each have a VM of
their own.

| VM | Class | Work |
| --- | --- | --- |
| `cache-a`, `cache-b` | latency-critical | memcached, 1 to 8 cores each; the client sends the requests |
| `tpch` | best-effort | database queries on every core it gets, up to 10 |
| `compute` | best-effort | one thread that never pauses |

## What you need

Two Linux machines, each with a checkout of this repository and `sudo`:

- The **server** runs Fluxion and the VMs. It needs an Intel CPU with KVM and at
  least 16 CPUs (hardware threads): 13 for Fluxion, which uses two itself and gives
  11 to the VMs, and the rest for Linux.
- The **client** sends the requests. It needs at least 8 CPUs.
- **A network link** between them without a router in between. Use a port on each
  side that carries nothing else, above all not your SSH session: Fluxion takes over
  the server's port. The demo uses the addresses 10.77.0.0/24 on this link.
- **kFlux**, the kernel module that moves the cores. The demo always uses it. It
  replaces the CPU idle handling of the whole server until you unload it, so use a
  machine that you may reboot and that nobody else is using.

Fluxion can drive the server's port in two ways. Choose one:

| | Regular driver | mlx5 |
| --- | --- | --- |
| Network card | any that Linux supports | NVIDIA/Mellanox ConnectX with the `mlx5_core` driver |
| How | through the Linux driver (AF_PACKET) | directly, bypassing the kernel |
| Requests per second in our tests | about 175,000 in total | at least 300,000 |

The client uses its regular driver in both cases.

## 1. Build

Run all commands from the root of the repository. On the server:

```bash
just setup install             # Ubuntu and Debian: installs what is missing
just build                     # host programs, example guests and kFlux
(cd hyperflux/apps/memcached_hyperflux && cargo build --release -p memcached-hyperflux)
cargo build --release --manifest-path toolings/Cargo.toml
cargo run --release --manifest-path eval/tpch/Cargo.toml --bin tpch-dataset-gen -- \
  --mode dummy --rows 60000 --out eval/tpch/dataset/demo
```

Then build Fluxion again, with external networking. Do this last, because
`just build` replaces it with one that has none. For the **regular driver**:

```bash
just build fluxion-dpdk
```

For **mlx5**:

```bash
sudo apt-get install rdma-core libibverbs-dev libbsd-dev
just build fluxion-dpdk all
```

On the client:

```bash
cargo build --release --manifest-path eval/memcached/Cargo.toml
```

## 2. Prepare the link

On the client, with the name of its port instead of `eth1`:

```bash
IFACE=eth1
sudo ip link set "$IFACE" up
sudo ip addr add 10.77.0.1/24 dev "$IFACE"
```

On the server, with the name of its port. It gets no address:

```bash
IFACE=eth1
sudo ip link set "$IFACE" up
```

Only for **mlx5**, reserve memory for the driver:

```bash
echo 128 | sudo tee /proc/sys/vm/nr_hugepages
```

## 3. Start the server

Choose 13 CPUs of one NUMA node, if possible the node of the network card.
`lscpu -e` and `cat /sys/class/net/$IFACE/device/numa_node` show them.

**Terminal 1**, the one where you set `IFACE`: load kFlux and start Fluxion.

```bash
CPUS=1-13                      # or a list, such as 2,4,6
sudo insmod hyperflux/kflux/kflux.ko
```

With the **regular driver**:

```bash
sudo hyperflux/target/release/fluxion --socket /tmp/fluxion.sock \
  --actuation-backend kflux --allowed-cores "$CPUS" --dpdk-af-packet-iface "$IFACE"
```

With **mlx5**:

```bash
PCI=$(basename "$(readlink "/sys/class/net/$IFACE/device")")
sudo hyperflux/target/release/fluxion --socket /tmp/fluxion.sock \
  --actuation-backend kflux --allowed-cores "$CPUS" --dpdk-pci-addr "$PCI"
```

**Terminal 2**: start the monitor. Make the window tall enough to see the history.

```bash
toolings/target/release/hf-cmon --socket /tmp/fluxion.sock
```

**Terminal 3**: start the VMs of [`vms.toml`](vms.toml).

```bash
hyperflux/target/release/hf-ctl --socket /tmp/fluxion.sock run --config demo/vms.toml
```

## 4. Send load

On the client, in two terminals:

```bash
demo/load.sh 10.77.0.40 5000 50000 150000 50000 5000 5000    # cache-a
demo/load.sh 10.77.0.42 5000 5000 5000 50000 150000 50000    # cache-b
```

Each number is a rate in requests per second that lasts ten seconds. The list
repeats until you press Ctrl-C, with a few seconds without load in between.

## 5. What to look for

- **Before the load**, `tpch` has 10 cores and `compute` has 1. The caches have
  none, because they have nothing to do.
- **With load**, first one cache grows and then the other, and `tpch` shrinks by as
  much. In the history, their bands widen and narrow in turn.
- **Between rounds**, `tpch` has its 10 cores back.
- **Core switching** shows how often cores move between VMs and how long that takes.

These are the cores we saw on a 2.4 GHz Xeon while the other cache had 5,000 requests
per second. Yours will differ:

| Load on one cache | Regular driver | mlx5 |
| --- | --- | --- |
| 5,000 | cache 1.0, `tpch` 8.0 | cache 1.0, `tpch` 8.0 |
| 50,000 | cache 1.6, `tpch` 7.3 | cache 1.7, `tpch` 7.1 |
| 150,000 | cache 2.7, `tpch` 5.8 | cache 3.7, `tpch` 5.2 |

After each round, `load.sh` prints the share of the planned requests that were sent
and answered (`goodput`) and the 99th percentile of the latency. If goodput falls
clearly below 99%, the rates are too high for the driver or the client.

Now try your own rates, or change the VMs in `vms.toml`.

If the load generator cannot connect, look at the VM's console with
`hyperflux/target/release/hf-ctl --socket /tmp/fluxion.sock serial-output --name cache-a`.
The VMs do not answer `ping`.

## 6. Stop

1. Press Ctrl-C in both terminals on the client, and `q` in the monitor.
2. Press Ctrl-C in Fluxion's terminal. It stops the VMs and exits.
3. Unload kFlux with `sudo rmmod kflux`.
4. To undo step 2, run `sudo ip addr del 10.77.0.1/24 dev "$IFACE"` on the client and,
   for mlx5, `echo 0 | sudo tee /proc/sys/vm/nr_hugepages` on the server.
