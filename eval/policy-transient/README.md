# Transient policy sensitivity

Measures how HyperFlux's minimum hold time, policy interval and cooldown affect
latency and throughput while load changes. It delegates workload setup, Packet
networking, builds, VM execution, and teardown to
`bench/mini-colocation/run.sh` and `scripts/run-colocation-scenario.sh`.
`eval/policy-sensitivity/` measures the same settings over settled windows.

## Commands

Run from the repository root on a host that runs nothing else. The runner takes
`/tmp/hyperflux-eval.lock` and refuses an already-running Fluxion daemon or
pre-existing `hf-col-host` / `hf-col-dpdk` links. Other runners must use the same
lock for it to serialize them. A process check alone cannot prevent a start race.

```bash
# Offline scenario generation, both workloads. No KVM or network setup.
eval/policy-transient/run.sh --quick --dry-run --skip-plot

# Live smoke/pilot: both workloads, one independent default trial each.
# Keep --skip-build only when the Packet-enabled binaries are current.
eval/policy-transient/run.sh --mode pilot --policy-timing --skip-build \
  --out-root results/policy-transient/pilot-UNIQUE

# HP capacity reference: same eight-core budget, HP alone, five repetitions.
eval/policy-transient/run.sh --mode reference --policy-timing --skip-build \
  --out-root results/policy-transient/reference-UNIQUE

# Full 230-trial sweep, admitted by matching pilot and reference reports.
eval/policy-transient/run.sh --mode full --repetitions 5 --seed 20260922 --policy-timing \
  --pilot-root results/policy-transient/pilot-UNIQUE \
  --reference-root results/policy-transient/reference-UNIQUE --skip-build \
  --out-root results/policy-transient/full-UNIQUE

# One configuration. This is not a sweep; it need not add the default.
eval/policy-transient/run.sh --mode single --workload memcached \
  --axis policy-interval --value 1000 --repetitions 5 --skip-build \
  --out-root results/policy-transient/single-UNIQUE

# Resume the saved plan, including its original retry budget and seed.
eval/policy-transient/run.sh --resume \
  --out-root results/policy-transient/full-UNIQUE

# Recompute tables, validation, summary, and figures without executing VMs.
eval/policy-transient/run.sh --analysis-only \
  --out-root results/policy-transient/full-UNIQUE
# Replot existing aggregate CSV only.
eval/policy-transient/run.sh --plot-only \
  --out-root results/policy-transient/full-UNIQUE

python3 -m unittest discover -s eval/policy-transient -p 'test_*.py' -v
```

Omitting `--out-root` creates `results/policy-transient/<UTC>-<random-id>/`.
New runs reject existing directories. Analysis and resume require an explicit
root, and every output root must resolve beneath repository `results/`.
`--quick` aliases pilot; `--extract-only` aliases analysis. Plotting uses
`PLOT_PYTHON`, then the Python running the script, and is skipped with a message
when that Python has no Matplotlib. `--skip-plot` turns it off.

Without `--skip-build`, the delegated runner builds the host, guests, and drivers
with its existing recipes. KVM access, passwordless sudo for Packet/kFlux setup,
matching kernel headers, a DPDK build, and the workload artifacts are required.
Do not substitute affinity actuation or another workload after a setup failure.

## Design and configuration semantics

HP is the existing Memcached or Webserver request-serving workload. LP is the
continuously busy TPC-H Q1 donor. Both have eight vCPUs; HP has a four-core
guarantee, LP zero, and both have zero spinning vCPUs. These guarantees are
reservation/harvest floors, not a claim that idle guest vCPUs execute continuously.
Networking is explicit Packet mode and actuation is kFlux.

The saved placement uses 10 distinct physical cores available in the invoking
process's affinity mask. Fluxion runs on two of them and gives eight to VMs.
Host drivers use the remaining physical cores, excluding SMT siblings of all 10.
Resume rejects a changed topology/affinity-derived placement. The delegated
scenario manifests and Packet info snapshots retain actual VM/core identities.

Each trial runs an unmeasured four-second low-rate warmup, then
`low0, high1, low1, ...`. Phases are at least two seconds. The first second is the
transition window; the rest of the phase is the settled window. Pilot uses one
cycle, full uses three by default. Full sweeps use at least five independent
trials per setting. Longer phases and more cycles are supported; transitions
within one trial remain correlated and are summarized before across-trial IQRs.

Default offered loads are Memcached 10K/60K requests/s and Webserver 10K/50K
requests/s. Validate them on your host and build. `validation.json` checks completion/offered ratios, errors,
sample counts, a rise in HP active cores, and LP capacity at low load. It rejects
missing evidence. These checks are admission criteria, not proof of tail precision.
`--mode reference` delegates to `hyperflux-alone` with an eight-core HP
reservation and the same workload, offered rates, warmup, and physical budget.
It tests capacity without LP interference; it is not a static-partition
colocation comparator. The full sweep requires both pilot and reference reports,
matching host/kernel, code, binaries, placement and load settings. Missing planned
trials, missing phase windows, non-finite metrics and stale manifest hashes reject
admission.

The settings under test:

| Environment variable | Field | Default | Zero and gate |
| --- | --- | ---: | --- |
| `FLUXION_POLL_US` | `poll_interval_us` | 10 us | Zero disables the slow-pass time gate; it does not disable allocation. Every-iteration wake/grant/control work continues for all values. |
| `FLUXION_MIN_HOLD_US` | `min_hold_time` | 100 us | Per-core elapsed ownership guard. Zero removes the time guard; other donor eligibility conditions remain. |
| `FLUXION_COOLDOWN_MS` | `cooldown_ms` | 500 ms | Directed donor/recipient pair guard, timestamped when a decision is planned. Zero expires pair entries immediately. LC reclaim of BE surplus bypasses this guard. A VM with work and no core only waits until the donor has had its core for 1 ms; the separate 50 ms fast-reclaim retry guard is unchanged. |

Definitions are in `hyperflux/hyperflux-vmm/src/orchestrator.rs`, environment
parsing and effective startup logging in `hyperflux/fluxion/src/main.rs`, and
sampling in `hyperflux/fluxion/src/dataplane.rs`. The source inserts pair timestamps while building the decision list, before
actuation. Invalid production environment
values warn and fall back to source defaults. This runner rejects invalid values
and ambient policy overrides, checks source-default drift, and compares the
actual daemon startup values with requested settings. Missing runtime evidence
fails the attempt; an environment variable alone is not verification.

| Axis | Full sweep values |
| --- | --- |
| Minimum hold, us | 0, 25, 50, 100, 200, 500, 1000 |
| Policy interval, us | 0, 10, 50, 100, 250, 500, 1000, 2000, 5000 |
| Cooldown, ms | 0, 50, 100, 250, 500, 1000, 2000 |

Sweep overrides always include the exact default. Zero-poll is a gate-disabled
comparison. Polling at 2000–5000 us and hold at 1000 us are stress settings, far
from the intended microsecond scale.
Each sweep varies one parameter and fixes the other two at verified defaults.
The seeded plan randomizes all workload/axis/value/repetition trials and records
a distinct driver seed and actual execution order.

## Measurements and limits

`transitions.csv` retains every transition, including partial failed attempts.
`metrics.csv` summarizes each attempt; `runtime.csv` exports available timing and fault/recovery counter deltas. `request-accounting.csv` retains driver-reported request and loss counts, with their scope. `metrics-median.csv` reports absolute
values, run-level IQRs, default-normalized ratios, independent trial counts,
failures, and exclusions. Figures show absolute HP latency, scheduled response,
LP throughput, transfers, and failure fractions. Missing measurements are blank.

- Memcached request RTT quantiles use successful requests assigned by submission
  time. Counts, errors, offered requests, and completion/offered ratios are
  separate; an offered request count is rate times duration, not observed sends.
  Completion rates separately use `complete_ns`; requests submitted during warmup
  are excluded even when their responses arrive later. The submission-cohort
  rates have explicit names. Driver accounting covers all measured phases,
  including `low0`, and exports scheduled/sent/response counts, schedule misses,
  late scheduling misses, and sent-but-incomplete operations. These categories
  do not identify timed-out requests. Missing timeout counters stay blank.
- Webserver supplies one-second wrk2 summaries, not mergeable histograms. A
  multi-bin window reports its maximum interval p99, explicitly not a pooled
  request p99. Socket errors do not cover every possible HTTP/application error.
  The analyzer separately recovers HTTP status errors from buffered `HF_INTERVAL`
  records only when every measured bin occurs exactly once. Missing or nonzero
  HTTP status-error accounting rejects pilot admission. HTTP success is not a
  validated application result; unavailable send/timeout counts remain blank.
- `first_harvest_us` measures scheduled phase boundary to the start of the first
  successful harvest toward the relevant
  role. It can miss pool grants and is not necessarily the first allocation
  action. There is no guest-demand-to-useful-execution endpoint in this analysis.
- `actuation_p99_us` is the median phase p99 of harvest-start-to-harvest-end spans.
  This is host actuation, not recipient application execution.
- LP throughput is the median measured-phase Q1 completions per wall-clock
  second. Transition and settled HP windows are separate; LP phase summaries
  cannot separate those windows. Incomplete LP queries are not counted as useful
  completed work.
- Active allocation tables include snapshot counts, min/max, population standard
  deviation and observed changes in active-core count per window. Fewer than two
  samples produce no standard deviation or change count. These measurements do
  not prove physical execution on every allocated core, nor resolve microsecond
  allocation changes or core-identity changes at the same active count.
- Hold and pair-cooldown counters show whether each gate executed. The two-VM
  experiment cannot establish HP cooldown sensitivity when LC pair blocks are
  zero. Non-LC pair blocks alone do not establish that claim.
- Original logs, info snapshots, and telemetry preserve fault/recovery counters.
  Missing recovery timestamps are not zero recovery latency.
- `--timing-diagnostics` enables existing `FLUXION_FAST_PASS_TIMING` for a
  pilot/single run. It is forbidden in full sweeps. This measures average slow
  pass duration, which includes more than policy planning. Use the separate
  policy collector below for allocator durations and adjacent execution intervals.
  Run matched instrumented/uninstrumented pilots to assess overhead before
  interpreting the diagnostics.

The runner reuses existing telemetry. Policy samples are bounded in memory,
while the optional runtime-resume collector uses its existing buffered writer.

## Attempts, failures, interruption, and resume

`plan.json` fixes the design, seeds, placement, order, and retry budget before
execution. `--max-attempts` defaults to one. Set it before the initial run to
predeclare bounded retries; resume cannot increase it. Retrying never renames or
deletes a failed trial. Performance summaries use the first valid success per
trial, while failure rates count all attempts. Retries are not independent runs.

Every attempt has its own `raw/trial-N/attempt-N/` directory with requested and
effective settings, command, logs, provenance, and durable state. SIGINT/SIGTERM
signals only that attempt's process group, allows the delegated cleanup 30
seconds, then bounds a stuck group with SIGKILL. The runner checks group exit,
interface removal, and restoration of the pre-run kFlux presence. It stops if
cleanup is unverified. It never uses global `pkill` or removes another daemon's
socket. After a hard kill, the runner can recover only its verified owned kFlux parked
threads, using PID, process-group, start-time and thread ownership checks. It
uses normal module removal and verifies cleanup; resume
refuses a still-live group or unverified resource restoration.

Analysis exclusions live in `exclusions.json`, separate from immutable execution
outcomes. Use them for observed measurement contamination; they remain counted
as exclusions rather than silently disappearing or becoming execution failures.

Metadata includes host/kernel, commit/dirty state, source diff and hashes,
topology/affinity, binary hashes, workload seeds, and delegated scenario/core
snapshots. `run-manifest.csv` indexes attempts; `validation.json` states whether
the pilot supports proceeding. All logs, CSVs, JSON, summaries and figures stay
under the chosen `results/` root.

## Additional timing diagnostics

`--policy-timing` enables `FLUXION_POLICY_TIMING=1`. The daemon records pure allocator calls into a preallocated buffer capped at
262144 samples. The stride is the next power of two at or above
`ceil(1000 / poll_us)`, with a minimum of one. Zero-poll uses stride 512. Thus
the default uses stride 128, while intervals of 1000 us or more retain every call.
Each sample retains ordered host start/end TSCs and the immediately preceding
policy-call start. It excludes metric collection, constraint-map construction,
and actuation. Fixed-capacity skips are not policy executions. `policy-timing.csv`
filters by measured phase timestamps, separates the first second from settled
windows, and rejects intervals crossing those boundaries. It reports sample
counts, means and p50/p99; deterministic subsampling can alias periodic behavior.
Dropped samples are explicit. Full-buffer data must not be treated as complete.

`--runtime-transfer-telemetry` enables the existing token-correlated runtime
resume collector. `runtime-resume.csv` reuses its clock and identity validator,
retains terminal outcomes, and groups by measured transfer-start phase. Its
endpoint is guest runtime resume, not useful application execution. The existing
`derived/runtime-transfers.json` retains collection-wide accounting including
warmup. These markers do not provide a guest-demand-to-useful-execution metric.

`first_observed_capacity_increase_us` in `transitions.csv` measures scheduled
phase start to the first allocation snapshot above the last pre-phase active
count, for HP on an up step and LP on a down step. Pool grants can contribute.
The nominal 100 ms snapshots can miss brief changes and do not timestamp the
actual allocation action. It is distinct from the higher-resolution harvest
start endpoint and from application execution.

`--memcached-connections` and `--memcached-pipeline-window` explicitly record the
existing driver's settings, defaulting to 64 and 1. Admission requires matching
settings.
Both collectors have a small but nonzero cost that varies with the workload and
settings. Prefer `--policy-timing` alone for sensitivity runs, treat runtime-resume
data as diagnostic, and measure overhead with paired runs on your host before
relying on small differences.

## Longer-run Memcached profile

Low request rates leave too few requests in each transition window for the
default sample criterion. `--admission-profile pooled-transitions --pilot-cycles 5 --cycles 5
--phase-sec 4 --memcached-low 500 --memcached-high 2500` selects the explicit
longer-run profile. Use `--workload memcached` with these options. Pilot,
reference and full modes must share the admission profile and load settings.

The profile retains one-second transition windows and pools successful request
RTTs across high transition windows within each run. Its primary figure uses
`up_pooled_first_p99_us`; the original median phase-p99 remains a companion
metric. Only independent runs contribute repetitions and run-level variability.
Admission requires at least five cycles, at least 1000 successful requests in
each high first-second window, and at least 10000 pooled per run. Settled
completion/offered ratios are aggregated separately for high and low phases
and must be 95–105%; core-budget, errors, and allocation checks remain required.
This avoids treating low-rate Poisson count fluctuations in one second as a
capacity failure. It does not claim precise tails from an arbitrary sample count.

## Postprocessing

These write beneath the supplied results root:

```bash
python3 eval/policy-transient/audit-run.py --root results/policy-transient/full-UNIQUE
python3 eval/policy-transient/summarize-timing.py --root results/policy-transient/full-UNIQUE
# Needs Matplotlib.
python3 eval/policy-transient/plot-allocation-reaction.py --root results/policy-transient/full-UNIQUE
```

Timing summaries weight means by sample count within each run and report median
phase p99s separately from pooled quantiles. Allocation plots report
observed/total phases at nominal 100 ms snapshot resolution. Use new roots and
the same code and binaries for the pilot, reference and full stages.
