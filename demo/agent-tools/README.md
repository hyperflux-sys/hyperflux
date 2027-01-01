# Demo: a VM for each tool of an agent

A coding agent calls tools: it searches code, looks up definitions, reads data. Here
each tool runs in a VM of its own, and between calls the VM has **no core at all**. When
the agent calls, Fluxion gives the tool up to eight cores within tens of microseconds,
taken from a video encoder that keeps the machine busy. When the answer is out, the
encoder has them back.

| VM | Class | Tools | Cores |
| --- | --- | --- | --- |
| `code-search` | latency-critical | search and read files, with ripgrep's libraries | 0 to 8 |
| `code-definitions` | latency-critical | find where a name is defined, with tree-sitter | 0 to 8 |
| `json-query` | latency-critical | jq filters on JSON files | 0 to 4 |
| `encoder` | best-effort | encodes video on every core that is left | 1 to 11 |

The agent runs on a second machine, for example [Claude Code](https://code.claude.com/docs).
It speaks the [Model Context Protocol](https://modelcontextprotocol.io) with the VMs
directly: each is an MCP server at its own address. The tools work on the source of the
Linux kernel, about 86,000 files, which all three VMs share and none can change.

## What you need

Two Linux machines, each with a checkout of this repository and `sudo`:

- The **server** runs Fluxion and the VMs. It needs an Intel CPU with KVM, 4 GB of free
  memory and at least 16 CPUs (hardware threads): 13 for Fluxion, which uses two itself
  and gives 11 to the VMs, and the rest for Linux.
- The **client** runs the agent, and asks the encoder for work. The agent needs Internet
  access if its model does.
- **A network link** between them without a router in between. Use a port on each side
  that carries nothing else, above all not your SSH session: Fluxion takes over the
  server's port. The demo uses the addresses 10.77.0.0/24 on this link.
- **kFlux**, the kernel module that moves the cores. It replaces the CPU idle handling
  of the whole server until you unload it, so use a machine that you may reboot and that
  nobody else is using.

The tools have no password and no encryption. Whoever is on the link can call them and
read the files, so use a private link and nothing secret.

## 1. Build

Run all commands from the root of the repository. On the server:

```bash
just setup install             # Ubuntu and Debian: installs what is missing
just build kflux
just build fluxion-dpdk        # Fluxion with external networking
(cd hyperflux && cargo build --release -p hf-ctl)
cargo build --release --manifest-path toolings/Cargo.toml
hyperflux/fluxos-std/build.sh  # Rust's standard library for the VMs
(cd hyperflux/apps/agent-tools && cargo build --release)
(cd hyperflux/apps/x264 && cargo build --release -p x264-hyperflux)
git clone --depth 1 --branch v6.12 https://github.com/torvalds/linux.git \
  demo/agent-tools/code/linux
```

The tools use three packages from repositories that are still private. Without access to
them, the command for `agent-tools` fails.

On the client:

```bash
cargo build --release --manifest-path eval/x264/Cargo.toml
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

## 3. Start the server

Choose 13 CPUs of one NUMA node, if possible the node of the network card.
`lscpu -e` and `cat /sys/class/net/$IFACE/device/numa_node` show them.

**Terminal 1**, the one where you set `IFACE`: load kFlux and start Fluxion.

```bash
CPUS=1-13                      # or a list, such as 2,4,6
sudo insmod hyperflux/kflux/kflux.ko
sudo hyperflux/target/release/fluxion --socket /tmp/fluxion.sock \
  --actuation-backend kflux --allowed-cores "$CPUS" --dpdk-af-packet-iface "$IFACE"
```

**Terminal 2**: start the monitor. Make the window tall enough to see the history.

```bash
toolings/target/release/hf-cmon --socket /tmp/fluxion.sock
```

**Terminal 3**: start the VMs of [`vms.toml`](vms.toml).

```bash
hyperflux/target/release/hf-ctl --socket /tmp/fluxion.sock run \
  --config demo/agent-tools/vms.toml
```

## 4. Keep the server busy

On the client. This asks the encoder for one video after the other for an hour:

```bash
eval/x264/target/release/x264-driver --addr 10.77.0.14:9095 --connections 4 \
  --duration-sec 3600 --out /tmp/hyperflux-demo-x264
```

The monitor now shows all 11 cores at `encoder` and none at the tools.

## 5. Connect the agent

On the client, in an empty directory, so that the agent has only the tools to work with.
For Claude Code:

```bash
mkdir -p ~/kernel-questions && cd ~/kernel-questions
claude mcp add --transport http code-search http://10.77.0.11/mcp
claude mcp add --transport http code-definitions http://10.77.0.12/mcp
claude mcp add --transport http json-query http://10.77.0.13/mcp
claude mcp list                # should say "Connected" three times
claude --allowedTools Agent mcp__code-search mcp__code-definitions mcp__json-query
```

Any other agent works too if it can use MCP servers over HTTP; give it the same three
addresses. To call a tool without an agent:

```bash
curl http://10.77.0.11/mcp -H 'Content-Type: application/json' -d '{
  "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
    "name": "search_code",
    "arguments": {"pattern": "\\bmutex_lock\\(", "output": "counts"}}}'
```

## 6. Ask

Questions about the whole kernel keep the tools busiest, above all if the agent starts
others that work at the same time:

> The source of the Linux kernel is in /linux on three tool servers.
> Documentation/process/deprecated.rst lists functions that new code should not use. For
> each of them, start one agent, all at the same time, that finds out how many uses are
> left in the whole kernel, which subsystem has the most, and where the replacement is
> defined. Give me one table.

And one for `json-query`:

> The source of the Linux kernel is in /linux on three tool servers. The JSON files in
> tools/perf/pmu-events describe the events that perf can count. Which event counts
> last-level cache misses of loads on each Intel server CPU, and how do its event code
> and unit mask differ between generations?

Ask both at once, in two terminals.

## 7. What to look for

- **While the agent thinks**, the tools have 0.0 cores and `encoder` has all 11.
- **When it calls**, the cores go to the tool that has work, and come back as soon as it
  has answered. Most calls take less than a second, so the history shows narrow peaks.
- **When several agents call at once**, `code-search` and `code-definitions` share up to
  10 cores, and `encoder` keeps the one that it is guaranteed.
- **Core switching** shows how often cores move and how long Fluxion takes for it.

To let the tools work on your own code, change `host_path` in `vms.toml`, or add another
directory to `attached_dirs`. The agent sees a directory under its label, such as `/linux`.

If the agent cannot connect, look at the VM's console with
`hyperflux/target/release/hf-ctl --socket /tmp/fluxion.sock serial-output --name code-search`.
The VMs do not answer `ping`.

## 8. Stop

1. On the client, remove the servers from the agent. For Claude Code, in the same
   directory: `claude mcp remove code-search`, and the same for the other two.
2. Press Ctrl-C at the load for the encoder, and `q` in the monitor.
3. Press Ctrl-C in Fluxion's terminal. It stops the VMs and exits.
4. Unload kFlux with `sudo rmmod kflux`.
5. To undo step 2, run `sudo ip addr del 10.77.0.1/24 dev "$IFACE"` on the client.
