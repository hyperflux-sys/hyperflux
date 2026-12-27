# Tools

Tools for people who run HyperFlux. They talk to Fluxion through the `hf-ctl`
library and have their own Cargo workspace, so their dependencies stay out of the
daemon's.

| Tool | What it does |
| --- | --- |
| [`hf-cmon`](hf-cmon) | Shows live, like htop, how VMs share the cores. |

## hf-cmon

```bash
cargo build --release --manifest-path toolings/Cargo.toml
toolings/target/release/hf-cmon --socket /tmp/fluxion.sock
```

From top to bottom, or side by side in a wide terminal, it shows:

- how many of the cores are used, and by which VMs;
- each core, with the share of the time that each VM had it;
- the VMs in the same colours, with their cores and how often they got one;
- the last minutes, if the terminal is tall enough;
- how often cores went from one VM to another or from the free pool to a VM, and
  how long Fluxion took for it: average, p50, p90 and p99.

Press `?` for the keys and what the columns mean. Use `--theme light` on a light
background and `--interval` for another refresh rate.

Like `hf-ctl`, it needs access to the control socket. It moves itself off the
cores that VMs use.

For scripts, `hf-ctl core-stats` prints the same numbers as JSON. They are totals
since the daemon or the VM started, so subtract two answers to get a rate.
