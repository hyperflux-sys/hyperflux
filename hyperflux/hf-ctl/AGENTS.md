# hf-ctl

CLI tool for managing VMs through the Fluxion daemon.

## Purpose

Provides a command-line interface for VM lifecycle management, communicating with the Fluxion daemon over a Unix socket using newline-delimited JSON protocol.

## Commands

| Command   | Description                          | Arguments                        |
| --------- | ------------------------------------ | -------------------------------- |
| `create`  | Create a new VM                      | `--max-cores N --memory M` plus optional scheduling flags |
| `boot`    | Load an ELF binary and boot a VM     | `--vm ID --elf PATH`             |
| `run`     | Create, load, and boot VM(s) in one step | `--config FILE` or `--max-cores N --memory M --elf PATH` |
| `destroy` | Destroy a running VM                 | `--vm ID`                        |
| `list`    | List all managed VMs                 | (none)                           |
| `metrics` | Show live orchestrator metrics       | `--vm ID` (optional)             |
| `info`    | Show Fluxion daemon status           | (none)                           |
| `park`    | Request safe parking of a vCPU       | `--vm ID --vcpu ID`              |
| `wake`    | Force-activate a dormant vCPU        | `--vm ID --vcpu ID --core ID`    |

## Usage

```bash
# === Unified run command (recommended) ===

# Run a single VM from CLI flags
hf-ctl run --max-cores 4 --memory 256 --elf ./path/to/guest.elf --initial-cores 2

# Run from a single-VM TOML config file
hf-ctl run --config vm.toml

# Run multiple VMs from a multi-VM TOML config file
hf-ctl run --config cluster.toml

# Config file with CLI overrides (single-VM only)
hf-ctl run --config vm.toml --max-cores 8 --initial-cores 4

# === Separate create + boot workflow ===

# Create a VM with 4 vCPUs and 64MB memory
hf-ctl create --max-cores 4 --memory 64
# Output: vm_id (e.g., "0")

# Create with explicit scheduling policy
hf-ctl create --max-cores 4 --memory 64 --guaranteed-cores 1 --initial-cores 2

# Convenience sugar: autostart means "try to start with one core"
hf-ctl create --max-cores 2 --memory 64 --autostart

# Boot with a guest ELF binary
hf-ctl boot --vm 0 --elf ./path/to/guest.elf

# === Management commands ===

# Check status
hf-ctl list
hf-ctl info
hf-ctl metrics

# Park a specific vCPU
hf-ctl park --vm 0 --vcpu 2

# Manually wake a dormant vCPU on a chosen core
hf-ctl wake --vm 0 --vcpu 1 --core 7

# Tear down
hf-ctl destroy --vm 0
```

## Config File Format (TOML)

**Single-VM** (`vm.toml`):
```toml
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
priority = "latency-critical"
guaranteed_cores = 1
initial_cores = 2
```

**Multi-VM** (`cluster.toml`):
```toml
[[vm]]
max_cores = 4
memory = 256
elf = "target/x86_64-unknown-none/release/many_threads"
priority = "latency-critical"
guaranteed_cores = 1
initial_cores = 2

[[vm]]
max_cores = 2
memory = 128
elf = "target/x86_64-unknown-none/release/hello_world"
priority = "best-effort"
```

Format auto-detection: tries multi-VM (`[[vm]]` array) first, falls back to single-VM (bare fields).

## Scheduling Flags

`create` and `run` scheduling flags:
- `--max-cores`: total number of vCPUs (elastic ceiling). This is the canonical VM width parameter.
- `--guaranteed-cores`: hard floor preserved after boot
- `--initial-cores`: best-effort bootstrap target
- `--autostart`: shorthand for `--initial-cores 1` when `--initial-cores` is omitted

Deprecated aliases (hidden, emits warning):
- `--vcpus`: alias for `--max-cores` on the `create` command

Precedence:
- explicit `--initial-cores` overrides `--autostart`
- boot must satisfy `guaranteed_cores` or fail
- boot only tries to satisfy the portion of `initial_cores` above the guarantee opportunistically

## Protocol

- Connects to Fluxion daemon via Unix socket (default: `/var/run/fluxion.sock`, override with `--socket`)
- Sends one JSON line, receives one JSON line
- Resolves relative ELF paths to absolute paths client-side before sending
- 5-second socket timeout to prevent hanging
- Shuts down write side after sending to signal end of request

## Response Format

```json
{
  "success": true,
  "message": "VM created",
  "data": { "vm_id": 0 }
}
```

- `success`: boolean indicating operation result
- `message`: human-readable status (printed with ✓/✗ prefix)
- `data`: optional structured data (pretty-printed to stdout)
- For `create` commands: outputs just the `vm_id` for scripting
- `boot` responses now include the configured floor/target plus the actual number of active cores assigned at boot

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
