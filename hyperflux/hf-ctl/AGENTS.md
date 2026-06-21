# hf-ctl

CLI tool for managing VMs through the Fluxion daemon.

## Purpose

Provides a command-line interface for VM lifecycle management, communicating with the Fluxion daemon over a Unix socket using newline-delimited JSON protocol.

## Commands

| Command   | Description                          | Arguments                        |
| --------- | ------------------------------------ | -------------------------------- |
| `create`  | Create a new VM                      | `--name NAME --max-cores N --memory M` plus optional scheduling flags |
| `boot`    | Load an ELF binary and boot a VM     | `--vm NAME --elf PATH`, optional `--arg VALUE`, `--env KEY=VALUE`, `--attach-dir LABEL=PATH` |
| `run`     | Create, load, and boot VM(s) in one step | `--config FILE` or `--name NAME --max-cores N --memory M --elf PATH`, optional `--attach-dir LABEL=PATH` |
| `destroy` | Destroy a running VM                 | `--vm NAME`                      |
| `list`    | List all managed VMs                 | (none)                           |
| `metrics` | Show live orchestrator metrics       | `--vm NAME` (optional)           |
| `info`    | Show Fluxion daemon status           | (none)                           |
| `tsc-freq` | Print calibrated host TSC frequency in Hz | (none)                      |
| `park`    | Request safe parking of a vCPU       | `--vm NAME --vcpu ID`            |
| `wake`    | Force-activate a dormant vCPU        | `--vm NAME --vcpu ID --core ID`  |
| `deschedule` | Park a vCPU and wait until its core is reclaim-safe | `--vm NAME --vcpu ID` |
| `schedule` | Activate a vCPU and wait until host activation completes | `--vm NAME --vcpu ID --core ID` |
| `set-core-set` | Set or clear a VM's allowed physical core set | `--vm NAME --cores LIST` or `--vm NAME --clear` |

## Usage

```bash
# === Unified run command (recommended) ===

# Run a single VM from CLI flags
hf-ctl run --name app --max-cores 4 --memory 256 --elf ./path/to/guest.elf

# Run from a single-VM TOML config file
hf-ctl run --config configs/hyperflux/single-vm.toml

# Run multiple VMs from a multi-VM TOML config file
hf-ctl run --config configs/hyperflux/multi-vm.toml

# Config file with CLI overrides (single-VM only)
hf-ctl run --config configs/hyperflux/single-vm.toml --max-cores 8

# === Separate create + boot workflow ===

# Create a VM with 4 vCPUs and 64MB memory
hf-ctl create --name app --max-cores 4 --memory 64

# Create with explicit scheduling policy and a Caladan-style spin floor
hf-ctl create --name app --max-cores 4 --memory 64 --guaranteed-cores 1 --spinning-vcpus 1

# Create a Packet-networked VM
hf-ctl create --name app --max-cores 4 --memory 64 \
  --net-mode packet --net-ipv4 10.77.0.40 --net-netmask 255.255.255.0 \
  --net-gateway 10.77.0.1 --net-mac 02:00:00:00:77:28

# Boot with a guest ELF binary and optional boot metadata
hf-ctl boot --vm app --elf ./path/to/guest.elf --arg worker --env MODE=bench --attach-dir config=/tmp/guest-config

# === Management commands ===

# Check status
hf-ctl list
hf-ctl info
hf-ctl tsc-freq
hf-ctl metrics

# Park a specific vCPU
hf-ctl park --vm app --vcpu 2

# Manually wake a dormant vCPU on a chosen core
hf-ctl wake --vm app --vcpu 1 --core 7

# Benchmark-grade lifecycle commands that wait for host-visible completion
hf-ctl deschedule --vm app --vcpu 1
hf-ctl schedule --vm app --vcpu 1 --core 7
hf-ctl set-core-set --vm app --cores 1-4,7
hf-ctl set-core-set --vm app --clear

# Tear down
hf-ctl destroy --vm app
```

## Config File Format (TOML)

**Single-VM** (`vm.toml`):
```toml
name = "app"
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
priority = "latency-critical"
guaranteed_cores = 1
spinning_vcpus = 1
allowed_cores = "1-4,7"
attached_dirs = [{ label = "config", host_path = "/tmp/guest-config" }]

[net]
mode = "packet"
ipv4 = "10.77.0.40"
netmask = "255.255.255.0"
gateway = "10.77.0.1"
mac = "02:00:00:00:77:28"
```

**Multi-VM** (`cluster.toml`):
```toml
[[vm]]
name = "latency-critical"
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
priority = "latency-critical"
guaranteed_cores = 1
spinning_vcpus = 1
allowed_cores = "1-4"
attached_dirs = [{ label = "config", host_path = "/tmp/vm0-config" }]

[[vm]]
name = "background"
max_cores = 2
memory = 128
elf = "target/x86_64-unknown-none/release/hello_world"
priority = "best-effort"
```

Format auto-detection: tries multi-VM (`[[vm]]` array) first, falls back to single-VM (bare fields).
Checked-in experiment configs live under repo-root `configs/hyperflux/`; workload-specific attached configs live under repo-root `configs/<workload>/`.
Paths inside TOML files are resolved relative to the TOML file directory. CLI path arguments are resolved relative to the caller's current working directory.
Networking defaults to disabled. Networked benchmark VMs must specify Packet identity through `[net]` in TOML or the `--net-mode packet` CLI flags.
Packet jumbo policy is per VM: use `[net] mtu = 9000` as the workload/app request and `[net] jumbo_frame = "auto"` unless the config itself is infrastructure-owned. For single-VM `run --config`, CLI network policy overrides are field-level: `--net-jumbo-frame enabled|disabled` and `--net-mtu N` update only those fields and preserve the config's Packet IP/MAC identity. `disabled` clamps the effective MTU to normal MTU even if the workload requested jumbo; `enabled`/`auto` keep the requested MTU subject to the active backend's admission checks.

## Scheduling Flags

`create` and `run` scheduling flags:
- `--name`: stable operator-facing VM name. Names are unique among live VMs, ASCII, non-numeric, at most 64 bytes, and may contain letters, digits, `-`, `_`, and `.`.
- `--max-cores`: total number of vCPUs (elastic ceiling). This is the canonical VM width parameter.
- `--guaranteed-cores`: reservation/floor admitted at create time
- `--spinning-vcpus`: guest resident-vCPU floor for voluntary idle yield only. Defaults to `0`; forced park/preemption still wins.
- `--allowed-cores`: optional Linux-style per-VM placement constraint, e.g. `1-4,7,9`. It caps active host placement but does not reduce VM width; Fluxion reports `effective_max_cores` and warnings when the set is narrower than `max_cores`.

Startup is scheduler-owned: `boot` arms the VM, then Fluxion admits the first
active vCPU through the normal allocator path.

## Protocol

- Connects to Fluxion daemon via Unix socket (default: `/var/run/fluxion.sock`, override with `--socket`)
- Sends one JSON line, receives one JSON line
- Resolves relative ELF paths to absolute paths client-side before sending
- Resolves attached directory host paths to absolute paths client-side before sending
- For `run --config`, TOML `elf` and `attached_dirs[].host_path` are resolved relative to the TOML file directory before canonicalization
- 5-second socket timeout to prevent hanging
- Shuts down write side after sending to signal end of request

## Response Format

```json
{
  "success": true,
  "message": "VM 'app' created",
  "data": { "name": "app", "vm_id": 0 }
}
```

- `success`: boolean indicating operation result
- `message`: human-readable status (printed with ✓/✗ prefix)
- `data`: optional structured data (pretty-printed to stdout)
- `create` responses include both `name` and internal `vm_id`; operators should use `name` for follow-up commands.
- For `tsc-freq`: outputs just the calibrated Hz value for scripting
- `boot` responses report `BootPending`; active cores are assigned later by scheduler wake decisions

## Dependencies

- `clap`: CLI argument parsing with subcommands
- `serde` + `serde_json`: JSON serialization
- `toml`: TOML config file parsing
- No dependency on `hyperflux-vmm` or `hyperflux-common` (standalone binary)

## Module Structure

- `main.rs`: CLI argument definitions, command dispatch, `handle_run` for unified workflow, socket communication
- `config.rs`: TOML config file parsing (single-VM and multi-VM formats), CLI override merging

## Tests

`cargo test -p hf-ctl` — covers JSON command construction, CLI parsing, TOML config parsing, and CLI override merging.
