# Independent repetitions

The `--campaign` option on the existing multi-runtime, bursty and
colocation-sweep entry points adds an immutable attempt ledger. It calls the
same workload launchers once per cell, with one inner repetition. Those
launchers create fresh workload VMs and Memcached state, run their normal
application preparation, and tear down their owned VM/network/module state.
TPC-H input files remain immutable. No experimental cells run concurrently.
All HyperFlux attempts explicitly use `--actuation kflux`. There is no affinity
fallback; unavailable kFlux blocks execution and is recorded as such.
The campaign holds `/tmp/hyperflux-eval.lock` and refuses active Fluxion or
pre-existing experiment interfaces.

Campaigns default to five repetitions. Without `--campaign` the entry points run
a single pass as before. The campaign's workload seed stays 1; its separate
order seed defaults to 20260922. Within each repetition the cell order is
shuffled. Colocation blocks contain one colocated run and two isolated
references (`nospin` and `spin8`) at the same load, with randomized arm order.
Use `--arms isolated-spin8` to collect only the spin references in a
separate campaign; existing campaign plans remain unchanged. The plan is written
before execution.
A cycle or bucket never counts as an independent repetition.

## Commands

Run from the repository root. Choose a new output directory on local,
asynchronous storage for each campaign. Live campaigns reject network filesystems
and mounts with `sync`, and record the accepted mount in `campaign.json`.
HyperFlux's client flushes per-request telemetry synchronously; an NFS results
directory can block response readers and invalidate the offered workload.
Use a directory such as `/tmp/hyperflux-repetitions`, then archive it when the
campaign ends. Analysis-only mode can read archived campaigns on NFS.
Admission checks do not establish that all local devices are fast enough;
validate achieved load in the pilot.

```bash
# A short hardware smoke, not performance evidence.
eval/multi-runtime/run.sh --campaign --mode smoke --repetitions 1 \
  --cases hyperflux-alone-nospin --rates 25000 --out-root /tmp/hyperflux-repetitions/smoke

# Full-duration subset, HF auto-yield and CH TAP, isolated and colocated.
eval/multi-runtime/run.sh --campaign --mode pilot \
  --out-root /tmp/hyperflux-repetitions/multi-pilot

# Every configuration and load in campaigns.json.
eval/multi-runtime/run.sh --campaign --out-root /tmp/hyperflux-repetitions/multi-full

# Four complete 10K/30K/50K cycles per repetition, every configuration.
eval/bursty/run.sh --campaign --out-root /tmp/hyperflux-repetitions/bursty-full

# Three pairs at selected loads, then the full paired sweep.
eval/colocation-sweep/run.sh --campaign --mode pilot \
  --out-root /tmp/hyperflux-repetitions/pairs-pilot
eval/colocation-sweep/run.sh --campaign --out-root /tmp/hyperflux-repetitions/pairs-full

# Spin references only (27 x 5).
eval/colocation-sweep/run.sh --campaign --arms isolated-spin8 \
  --out-root /tmp/hyperflux-repetitions/pairs-spin8-full

# Explicit subset. Rates are whitespace-separated integers.
eval/multi-runtime/run.sh --campaign --cases ch-alone-tap ch-static-tap \
  --rates 25000 65000 --repetitions 5 --order-seed 42 \
  --out-root /tmp/hyperflux-repetitions/ch-subset

# Resume uses the saved plan and skips every existing attempt, including failures.
eval/multi-runtime/run.sh --campaign --resume --out-root /tmp/hyperflux-repetitions/multi-full

# Recompute summaries without running workloads.
eval/multi-runtime/run.sh --campaign --analysis-only --out-root /tmp/hyperflux-repetitions/multi-full
# Figures; needs a Python with matplotlib.
python3 eval/common/repetition_plot.py --root /tmp/hyperflux-repetitions/multi-full
# The multi-runtime latency figure, from the medians of a campaign.
python3 eval/multi-runtime/campaign_medians.py --root /tmp/hyperflux-repetitions/multi-full --out medians.csv
python3 eval/multi-runtime/plot.py --csv medians.csv --out-dir .

python3 -m unittest discover -s eval/common -p test_repetitions.py -v
```

`--dry-run` generates delegated scenarios in a separate campaign; it never
produces measured results and cannot be resumed as a live campaign. The
`smoke` mode shortens clean windows to 1/1/2/1 seconds, so it cannot support
performance comparisons. Bursty smoke retains complete timing semantics.
`--timeout` defaults to 1200 seconds per attempt, including build/setup.

## Campaign matrix and settings

[`campaigns.json`](campaigns.json) lists the cells of each suite: fifteen
configurations by eight rates for multi-runtime, six cases for bursty, and the
rates of each workload pair for colocation-sweep. Edit it, or pass `--cases` and
`--rates`, to run something else.

Multi-runtime cells use 10 seconds priming at 10K/s, 10 seconds zero-request
drain, 30 seconds measurement and 10 seconds cooldown.

The burst campaign uses 10K/30K/50K rates, 5 seconds unmeasured 10K warmup, 60
measured seconds, four cycles of 5-second phases, and 100 ms buckets. The oracle
HP budgets are 2/4/6 cores with complementary LP 6/4/2. Baseline start
acknowledgement and actuation stay in the existing burst launcher. Prime, drain
and cooldown fields are inactive under its `bursty` phase model. HyperFlux
remains demand driven and all experiments retain their Packet/TAP/vhost network
paths.

The paired sweep joins isolated references by `lc_app == app` and equal
`rate_rps`. Inputs are SF-0.1 Q1, webserver compute_iters 32000, and the existing
Memcached/x264 inputs and allocation settings. Saved per-run manifests and
generated scenarios are the authority for effective settings.

## Evidence, failures and resume

Each attempt keeps stdout/stderr, its delegated raw result directory, start
metadata and finish status. Metadata records commit, dirty diff, helper source
hashes, host, exact kernel, CPU topology/affinity and relevant environment
settings. Delegated manifests capture effective placement, policies, workloads
and timing.

No automatic replacements occur. Failed and incomplete attempt directories
are skipped on resume. A replacement requires a separately named campaign and
a written reason linking the original attempt. A timeout stops the campaign
for cleanup inspection. Missing output is not a zero measurement. Analysis
keeps planned, attempted, completed and latency-valid counts separate.
Disclose changes to code or environment between campaigns when you report
results. Do not combine smoke and full-duration measurements.

## Metric definitions

Per-run Memcached p99 comes from request RTTs, including driver queue delay.
Bursty phase membership is the half-open interval `[start, end)` of `submit_ns`.
A reply after phase end remains in its submission cohort. Completion-window
throughput instead counts `complete_ns` within that window, including replies
to earlier submissions. Phase p99 is computed from requests, never bucket p99s.
The bucket/phase `goodput_pct` counts successful recorded replies;
`achieved_offered_ratio` preserves the driver's completed replies divided by
nominal offered requests, rate times duration. Both definitions remain visible.

`phase-accounting.csv` records per-phase sent counters after the workload ends.
Counters are local to sender threads and merged after join. No additional
shared atomics or per-request I/O are added. Sent includes a send attempted by
the driver, matching its existing total sent counter. Incomplete equals sent
minus recorded replies. Raw records without these phase counters leave
incomplete counts explicitly unavailable. Unrecorded offers
include both unsent and sent-but-incomplete work. Failed reply counts exclude
expected GET misses. A driver failure before output remains a failed attempt.

Across-run summaries use the median of per-run statistics. Quartiles use
Hyndman-Fan type 7, linear interpolation at `(n-1)*q`; request percentiles retain
the existing nearest-rank convention. Output includes individual values and
min/max. p99 summaries condition on latency-valid completed attempts; throughput
and completion ratios condition on completed attempts. Invalid run values stay
in the attempt CSV and supplementary scatter plot. With five repetitions these
are descriptive spreads, not narrow confidence intervals.

Paired ratios divide colocated by isolated p99 inside the same block. Their
median is not the ratio of separately aggregated medians. Missing/invalid arms
invalidate the ratio and remain in the block counts. Core allocation means and
raw `core_usage.csv` are preserved where recorded.

Illustrative selection is declared in the campaign manifest before execution:
the first completed, fully recorded repetition in planned order, regardless of
latency. `illustrative-traces.json` records the chosen attempt IDs; all source
traces remain in their attempt directories. Plots do not pool or overlay
execution traces. Figures live under `analysis/figures`.

## Audits

```bash
python3 eval/common/repetition_audit.py --root /tmp/hyperflux-repetitions/multi-full
```

The raw auditor checks the first completed attempt per configuration, and both
arms for each paired workload. Memcached uses request RTT records. TPC-H uses
request telemetry and query-ID ranges from scheduled-phase sent counters; this
keeps requests in their original cohort even if execution crosses a phase
boundary. Missing or duplicate IDs and phase errors prevent an exact check.
Webserver retains wrk2's printed p99, request counts and cumulative histogram
spectrum. Its audit checks those outputs and a quantile bound, but cannot
reconstruct unavailable individual request samples. Calibration may make the
histogram count smaller than the throughput count. Do not present that check
as an exact raw-request p99 recomputation. Audits save their source and hash
under `analysis/audit-source` and `raw-audit-provenance.json`.

HyperFlux LP phase progress uses x264 host-TSC completions against the scenario
manifest's shared phase windows. Baseline LP phase progress stays unavailable
when only separate driver clocks exist; its full-run LP throughput is retained.
Illustrative allocation traces use sample index when a shared time conversion
has not been established. Their captions identify the single selected run.

Keep launcher/driver files unchanged while a campaign is running. Each campaign
archives source hashes and copies; each finished attempt records binary hashes. A
changed environment or source revision requires a separately named campaign and a
documented comparison limitation.

A paired instrumentation audit uses the same full-duration isolated cell, with
phase counters enabled and disabled in seeded within-block order:

```bash
python3 eval/common/repetition_overhead.py --out-root /tmp/hyperflux-repetitions/counter-audit
```

For a direct audit of per-request client telemetry on local disk:

```bash
python3 eval/common/repetition_overhead.py --instrumentation workload-metrics \
  --out-root /tmp/hyperflux-repetitions/logging-audit
```

This varies only the generated scenario's `emit_workload_metrics` setting through
`MINI_EMIT_WORKLOAD_METRICS=true|false`; phase counters remain enabled. Raw latency
CSV and native summaries remain available in both arms. The default stays `true`,
and logging-disabled runs are separate diagnostics.
The scenario runner defaults to kFlux-only matrices, including custom scenarios.

The audit defaults to five pairs. `HF_REPETITION_PHASE_ACCOUNTING=0` disables
only the new local counters and their post-run file. A completion-ratio change
greater than 5% is flagged for investigation; this is a descriptive check, not
a confidence bound. Never mix counter-disabled runs into a burst campaign.

Per-VM TAP names are short, because a long UID can push a name past Linux's
15-byte interface-name limit. These names do not alter IPs, queue counts,
TAP/vhost choice or allocation. The
campaign terminates leftover processes only in its own new process group and
records cleanup before proceeding. This prevents failed setup children from
racing the next cell's shared build directory.

Resume refuses changed execution-source hashes or changed recorded environment
settings. Analysis-only can use an updated deriver because it writes a separate
analysis directory and leaves attempts unchanged.

For paired Webserver/TPC-H data, the summaries have no native
loss-adjusted validity flag. Their eligibility checks cover successful exit,
recorded p99 and zero reported errors; `latency_valid_basis` says so explicitly.
Memcached preserves its native loss-adjusted flag. Always inspect achieved/
offered ratio alongside paired latency, especially near saturation.

Every recorded burst trace and paired allocation trace also gets a separate
PNG under `analysis/figures/individual-traces/`. These supplementary plots do
not change which repetition is the illustrative one. Figure provenance hashes
the plotting script and every actual summary/trace input used for rendering.
