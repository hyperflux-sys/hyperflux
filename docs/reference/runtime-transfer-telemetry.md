# Optional transfer-to-runtime telemetry

The default is off. Enable `telemetry.emit_runtime_transfers` in a scenario, or
use `bench/mini-colocation/run.sh --runtime-transfer-telemetry` with the normal
workload arguments. A standalone Fluxion daemon accepts
`--runtime-transfer-telemetry --telemetry-output PATH`.

## Endpoint and clocks

A `runtime_transfer` record measures transfer actuation entry in `begin_harvest`
through the ordered timestamp written by a fresh recipient FluxOS resume marker.
The guest marker runs after consuming `Activate`, restoring residency, and
publishing `Running`. It proves guest-runtime execution on the target vCPU;
it is not application progress or a first-instruction measurement. The
`harvest_event` record keeps its own host timing. `host_end_tsc` in the
`runtime_transfer` record is sampled immediately before `harvest_event` is emitted.

Schema 2 uses `guest_resume_host_tsc - start_tsc` for the primary latency.
FluxOS takes an ordered timestamp at the marker and publishes it with the token.
The host maps `guest_resume_tsc_raw` into its own domain by adding the recipient
vCPU's host-owned `guest_to_host_tsc_offset`, with wrapping 64-bit arithmetic.
The VMM obtains this exact offset from KVM's `KVM_VCPU_TSC_OFFSET` attribute at
vCPU creation; it does not enable TSC scaling or rewrite guest TSC afterward.
No ioctl or clock calibration is added to the transfer dataplane. A changed
clock model, VM migration, or guest TSC writes would require renewed validation.
The marker capability is version 2; guests with another version are not supported.

`guest_clock_status` is `valid` only when the mapped marker is between actuation
start and host observation. Out-of-range timestamps remain in raw records with
`before_actuation` or `after_observation`, but cannot supply guest latency.
These bounds catch inconsistencies; they do not independently prove cross-core
TSC synchronization. Host preparation and KVM validation remain necessary.

`observed_tsc - guest_resume_host_tsc` reports observation delay separately.
`observed_tsc - start_tsc`, converted with `host_tsc_khz`, remains an upper bound on
time to the guest marker. `last_unobserved_tsc` is the host timestamp before the
last negative read, or actuation start if there was none. The interval through
`observed_tsc` exposes observation uncertainty; do not subtract it as a measured
polling overhead. Observation may occur before host completion. The guest timestamp
can precede the last negative read because timestamping precedes acknowledgement
publication. Host frequency calibration alone does not establish the offset;
the separate KVM mapping does. Schema-1 records have no such mapping and are
observation-only, with `missing_clock_mapping` in guest timestamp outcomes.

## Correlation and lifetime

The second half of the reserved telemetry page contains 64 independent
32-byte vCPU slots. The synthetic probe in the first half is unchanged. The
host owns the request token; FluxOS owns the version, acknowledgement, and raw
TSC. Shared-memory fields are atomic, with release/acquire publication. Tokens
are unique within a collector lifetime and exhaustion disables further arming.
Records also carry the daemon UUID, recipient VM UUID, donor/recipient vCPUs,
harvest ID, core, and backend.
VM reset clears the private telemetry page before reuse.

The host arms only a recipient whose host/guest states agree on Parked/ParkAck
or Yielded/Yield, with no pending command. Other attempts are explicitly excluded.
FluxOS captures the request before reading the command, then acknowledges that
captured token on resume. A stale resume cannot acknowledge a newer token.
A capture racing publication can miss an activation and eventually time out;
it cannot manufacture fresh evidence. No scheduling pause or retry is used to
obtain a sample. Repeated acknowledgement preserves the first marker.

Different vCPUs can have concurrent requests. A subsequent wake of a pending
vCPU supersedes the old request; VM removal and teardown close pending attempts.
A successful sample requires both actual recipient-transfer host completion and
matching guest evidence. Failed actuation disarms the request permanently.
Donor restoration never completes a runtime-transfer record, even when a
harvest record reuses its ID and reports a positive core count.

## Records and exclusions

Schema version 2 uses `kind=runtime_transfer`. An eligible attempt emits `started`
followed by one terminal record. Excluded attempts emit one record. Outcomes
include `observed`, `unsupported_guest`, `recipient_not_quiescent`,
`token_exhausted`, `pending_capacity`, `superseded`, `timeout`, `vm_destroyed`,
`vm_stopped`, `shutdown`, and the actuator's explicit failure reason. A retained start without
a terminal record is incomplete. The deadline is 100 ms, not a success filter
that silently retries. `forced_preemption_proven=false` means no per-attempt
proof was collected; the harvest mechanism label must not supply that proof.

Run the reporter manually for in-process or interrupted runs:

```sh
python3 eval/scenarios/scripts/summarize-runtime-transfers.py raw/telemetry.jsonl \
  --output derived/runtime-transfers.json
```

The reporter uses `runtime_transfer_analysis.py` for identity, clock checks, and
nearest-rank percentile definitions shared with the other analysis scripts. It ignores
donor-restoration records, excludes duplicate terminals and
invalid timing, and reports all outcome counts. Host timing is reported both
for observed resumes and for all terminal attempts with host completion, including
progress timeouts. Raw records remain the source
for distribution analysis. A missing collection-close record, malformed input,
dropped output, or writer errors marks the collection incomplete.

## Cost and limits

Disabled guests perform one atomic token read at each control check and no marker
TSC reads or acknowledgement writes. There is no guest compile-feature requirement;
the host's zero request token disables recording. Enabled attempts add token
publication, a guest timestamp and acknowledgement, and bounded host polling.
The collector scans at most 256 pending attempts per pass without waiting.

A dedicated writer on the configured control CPU handles new records through a
4096-record bounded queue.
The dataplane serializes/enqueues records but never waits for disk or guest
progress. Overflow emits warnings and a dropped-record count at collection close;
it makes the result incomplete rather than silently biasing the sample set.
That count covers this queue only; see [the log format](telemetry-format.md) for
losses in the daemon's file writer, which all record kinds then pass through.
An abrupt process death can lose queued records. Adjacent guest slots share cache
lines, and enabled polling adds coherence traffic. Compare identical placements
with collection off/on before attributing latency differences to provisioning.

Performance validation must inspect current topology, isolation, effective IRQ
affinity, frequency settings, and the active backend. Run server preparation via
`scripts/perf-prep.sh` separately from experiment-specific CPU placement.
