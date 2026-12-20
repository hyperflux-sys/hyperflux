# HyperFlux Evaluation Scaffold

This directory is the canonical home for experiment drivers and shared evaluation helpers.

## Layout

- [resource-efficiency/](resource-efficiency/README.md)
  - ServerlessBench-inspired within-invocation TCP-wait / eight-thread-compute experiment.
  - Dynamic sharing versus fixed 2:6 and 8:0, with raw evidence under `results/resource-efficiency/`.

- [common/testbeds/](common/testbeds/README.md)
  - Where load generators run: `same-host` (default) or a two-host profile
    (client host over an mlx5 link), selected with `HF_TESTBED` for the
    HyperFlux launcher, the Firecracker/Cloud Hypervisor baselines and
    resource efficiency.

- `eval/run.sh`
  - Canonical entry point for creating a results directory, capturing run metadata, and optionally executing a command.
- `eval/experiments/`
  - Future experiment-specific drivers.
  - Expected filenames:
    - `exp1-microbench.sh`
    - `exp2-burst.sh`
    - `exp3-safety.sh`
    - `exp4-overhead.sh`

## Operator Flow

1. Prepare the host:
   - `just bootstrap-check`
   - `just bootstrap-install`
   - Until the next login shell refreshes groups, use `sg kvm -c '...'` for KVM-backed commands.
2. Choose the experiment name and actuation mode:
   - Use a short, stable experiment name, such as `packet-net` or `colocation`.
   - Actuation mode should be explicit: `kflux`, `affinity`, `static`, `allocator-off`, or another concrete mode.
3. Start a run directory:
   - `./eval/run.sh exp1 kflux pilot -- <command ...>`
4. Inspect the generated run directory under `results/[exp-name]/YYYY-MM-DD/`.

## Required Per-Run Metadata

Every run directory must contain at least:

- `metadata.env`
  - UTC date/time
  - hostname
  - kernel release
  - git commit
  - git dirty state
  - experiment name
  - actuation mode
  - optional label
- `command.txt`
  - The exact command intended for the run.
- `notes.md`
  - Free-form operator notes including host topology, isolated cores, and workload-specific details.

If a command is executed through `eval/run.sh`, it should also produce:

- `stdout.log`
- `stderr.log`

## Design Rules

- Keep experiment logic out of `results/`; results are data only.
- Keep experiment naming stable across runs so result directories are easy to compare.
- Record actuation mode explicitly even when it seems obvious from the command.
- Do not let later tasks invent alternate output roots; `results/[exp-name]/[date]/...` is the standard.
