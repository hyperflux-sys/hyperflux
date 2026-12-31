# Time slices

When threads of one VM have to share a vCPU, Fluxion interrupts the running one after
its time slice, so that another one gets a turn. This benchmark measures what these
interrupts cost on your machine.

## Choosing a time slice

Set it for each VM with `hf-ctl create --time-slice-us` or `hf-ctl run --time-slice-us`,
or with `time_slice_us` in its TOML file. The defaults are 100 µs for latency-critical
VMs and 1000 µs for best-effort VMs.

- A **shorter** slice lets waiting threads run sooner.
- A **longer** slice leaves more time for the program itself. Each interrupt takes the
  guest several microseconds. After it, the next thread may have to load its data into the
  CPU caches again.
- **0** turns the interrupts off. A thread that never waits or yields then keeps its vCPU
  for as long as it computes. Other threads, also those whose `sleep` is over or for whom
  data has arrived, wait until then, unless another vCPU of the VM can run them. Use it
  only for programs whose threads all give way.

The smallest slice is 10 µs, because Fluxion does not look more often than that. How often
it looks also limits how exact a short slice is.

The slice only matters while more threads want to run than the VM has running vCPUs, or
while packets arrive. A thread that has its vCPU for itself is not interrupted.

## Run

Needs `/dev/kvm` and three idle cores, but neither root nor kFlux. Run it on a machine
that does nothing else, and [tune the host](../../docs/reproducing.md#5-tune-the-host)
first.

```bash
bench/time-slice/run.py --cores 2,4,6
```

`--slices`, `--working-sets`, `--reps` and `--milliseconds` change what is measured.

The guest is
[`time_slice_probe`](../../hyperflux/hyperflux-guest-apps/examples/time_slice_probe.rs):
two threads on one vCPU that compute and never give way. Each goes through its own memory,
the working set, again and again. This is the worst case, because somebody always waits.

## Output

`summary.tsv` has the medians for each slice and working set:

| Column | Meaning |
| --- | --- |
| `interrupts_per_s` | Interrupts per second |
| `lost_percent` | How much less work the two threads did than without interrupts |
| `us_per_interrupt` | The lost time per interrupt. It includes loading the working set again |
| `longest_pause_us` | The longest time that a thread had to wait for its turn |

With long slices there are few interrupts, so `us_per_interrupt` is not exact, and small
losses are lost in the noise. More `--reps` help.

These are the losses that we saw on a 2.4 GHz Xeon without turbo. Yours will differ:

| Slice | Working set 4 KiB | 16 MiB |
| --- | --- | --- |
| 20 µs | 32% | 37% |
| 100 µs | 11% | 16% |
| 1000 µs | 1% | 6% |

`runs.jsonl` has every run, and `fluxion.log` the messages of the daemon.
