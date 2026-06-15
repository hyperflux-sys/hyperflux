# Warm-Start Latency Harness

This harness measures the same hello-world runtime matrix as
`eval/cold-start`, but moves all runtime setup and native prewarm work outside
the timed interval. It reuses the shared guests and asset builders in
`eval/common/hello_matrix.py`.

## Measurement Boundary

The output files record the exact boundary for every target in
`measurement-audit.csv`.

- HyperFlux: delegates to `bench/vm-warm-startup/run.sh` and reports canonical
  warm-pool `boot_latency_ns` samples.
- Hyperlight: creates a `MultiUseSandbox` snapshot once, then measures
  `restore(snapshot) + PrintOutput(...)`.
- Dandelion: uses the eval-local direct KVM runner, parses/caches the hello
  function outside the timed interval, then measures internal
  `LoadStart -> EngineEnd`.
- Cloud Hypervisor: boots a template VM to the hello marker, snapshots it, then
  measures new-process restore through `vm.resume`.
- Firecracker and Unikraft-on-Firecracker: boot a template microVM to the hello
  marker, create a full snapshot, then measure new-process `snapshot/load` with
  `resume_vm=true`.

Targets whose installed/runtime-native warm mechanism cannot be exercised with
the shared hello guest are still emitted in the full matrix with
`status=unsupported` and a concrete reason.

## Prewarm Scope

The current warm-start matrix intentionally uses each runtime's native warm
mechanism, so the rows do not all prewarm the same amount of guest state. Treat
`summary.csv` as a native-mechanism matrix, not as a single apples-to-apples
VM-infra-only comparison.

| Target | Prewarmed Before Timing | Guest App State Before Timing | Interpretation |
| --- | --- | --- | --- |
| `hyperflux` | VM infrastructure shell only | Guest ELF is read, loaded, and booted again for each measured sample | Infra-prewarm path; app load and guest boot are included. |
| `hyperlight` | Sandbox plus loaded/evolved guest binary | Guest image is snapshotted before the measured `PrintOutput` readiness call | App image is preloaded; readiness invocation is included. |
| `dandelion` | Dandelion KVM engine plus cached function object | Hello function is parsed once; each sample loads a fresh KVM context and runs it | Control plane excluded; app image cached, KVM load/run measured. |
| `cloud-hypervisor` | Whole guest VM snapshot | Linux initramfs has already emitted the hello marker before snapshot | Whole-instance restore; guest boot and app init are excluded. |
| `firecracker` | Whole guest microVM snapshot | Linux initramfs has already emitted the hello marker before snapshot | Whole-instance restore; guest boot and app init are excluded. |
| `unikraft-firecracker` | Whole Unikraft guest snapshot | Unikraft hello kernel has already emitted the hello marker before snapshot | Whole-instance restore; guest boot and app init are excluded. |
| `nanvix`, `kata-*`, `unikraft-qemu`, `unikraft-kvm` | Not measured | Not measured | Emitted as unsupported until a self-contained native warm path is wired. |

For a comparison that claims VM-infra-only warm start, keep `hyperflux` in a
separate group unless the snapshot-based rows are rebuilt so the snapshot is
taken before the hello app is loaded or entered. Conversely, whole-instance
snapshot rows should only be compared against a HyperFlux whole-instance
snapshot path, which this harness does not currently implement.

## Usage

```bash
cd eval/warm-start
make list
make run TARGETS=all ITERATIONS=50 WARMUP=5 PRIME=3
```

For a quick sanity check on supported native warm paths:

```bash
make smoke
```

Results are written under `results/latest` by default:

- `summary.csv`: one row per target.
- `measurement-audit.csv`: native prewarm mechanism and timed boundary.
- `manifest.json`: host facts, config, and per-target result metadata.
- `<target>/samples.csv`: per-iteration samples including warmup rows.

Cloud Hypervisor defaults to the installed binary's copy restore path for
portability. Set `CH_RESTORE_MODE=ondemand` only when the local binary exposes
that restore option.
