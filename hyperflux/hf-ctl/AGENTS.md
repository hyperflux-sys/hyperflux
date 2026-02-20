# hf-ctl

CLI tool for managing VMs through the Fluxion daemon.

## Purpose

Provides a command-line interface for VM lifecycle management, communicating with the Fluxion daemon over a Unix socket using newline-delimited JSON protocol.

## Commands

| Command   | Description                          | Arguments                        |
| --------- | ------------------------------------ | -------------------------------- |
| `create`  | Create a new VM                      | `--vcpus N --memory M` (MB)      |
| `boot`    | Load an ELF binary and boot a VM     | `--vm ID --elf PATH`             |
| `destroy` | Destroy a running VM                 | `--vm ID`                        |
| `list`    | List all managed VMs                 | (none)                           |
| `metrics` | Show live orchestrator metrics       | `--vm ID` (optional)             |
| `info`    | Show Fluxion daemon status           | (none)                           |
| `park`    | Request safe parking of a vCPU       | `--vm ID --vcpu ID`              |

## Usage

```bash
# Create a VM with 4 vCPUs and 64MB memory
hf-ctl create --vcpus 4 --memory 64
# Output: vm_id (e.g., "0")

# Boot with a guest ELF binary
hf-ctl boot --vm 0 --elf ./path/to/guest.elf

# Check status
hf-ctl list
hf-ctl info
hf-ctl metrics

# Park a specific vCPU
hf-ctl park --vm 0 --vcpu 2

# Tear down
hf-ctl destroy --vm 0
```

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

## Dependencies

- `clap`: CLI argument parsing with subcommands
- `serde_json`: JSON serialization
- No dependency on `hyperflux-vmm` or `hyperflux-common` (standalone binary)

## Tests

`cargo test -p hf-ctl` — covers JSON command construction for all 7 command types.
