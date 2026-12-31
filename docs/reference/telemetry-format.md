# Unified telemetry log format

The on-disk format of the structured telemetry that experiment runs write.

## 1. File format

The unified telemetry log is a **JSON-Lines** file: one JSON object per line, `\n`-terminated, UTF-8.
Canonical path:
```
results/<exp-name>/<YYYYMMDDTHHMMSSZ>/telemetry.jsonl
```

The log is **append-only**. Workload drivers and the in-process scenario runner write each record before continuing. The Fluxion daemon buffers harvest events until the next snapshot (100 ms) or 8 KiB, and a background thread pinned to `--telemetry-core` (default: the control core) writes them. A crash loses what was still buffered or queued. If the disk falls far behind, batches are dropped and the daemon logs `telemetry file is incomplete` at shutdown. Disk write errors are not reported. The scenario runner writes the log to `raw/telemetry.jsonl` in its snapshot directory; `snapshot-derive` accepts both locations.

---

## 2. Common fields

Every record carries these two fields at the top level:

| Field | Type | Description |
|-------|------|-------------|
| `kind` | string | Discriminator. One of `harvest_event`, `timing_point`, `workload_metric`, `system_state_sample`, `allocation_snapshot`, `policy_snapshot`, `runtime_transfer`, `runtime_transfer_collection`. |
| `schema_version` | integer | Version of this record kind. Current: `harvest_event` 2, `workload_metric` 1, `allocation_snapshot` 2, `policy_snapshot` 1. See §4 for the bump rule. |

Records MAY also carry an `rdtsc_at_emit` top-level field (u64) naming the rdtscp value captured at emission time on the emitter's host core. For `harvest_event` specifically, this value duplicates the `rdtsc_at_emit` field embedded inside the Rust struct; readers should prefer the top-level field when present.

---

## 3. Record kinds

### 3.1 `harvest_event`

Emitted on every cross-VM core reallocation (harvest), including failed ones.

Serialization tracks the `HarvestEvent` C-ABI struct in `hyperflux-common/src/telemetry.rs` field-for-field, preserving Rust field names as JSON keys. The `reserved: [u8; 38]` padding field is not serialized (see §7).

| Field | JSON type | Rust type | Notes |
|-------|-----------|-----------|-------|
| `kind` | string | — | Always `"harvest_event"`. |
| `schema_version` | integer | `u32` | Collapses with the outer common field into one key (same value). |
| `rdtsc_at_emit` | integer | `u64` | Emitter-local rdtscp at record write. |
| `harvest_id` | integer | `u64` | Monotonic per-Dataplane. |
| `harvest_start_tsc` | integer | `u64` | `rdtscp` at `actuate()` entry. |
| `harvest_end_tsc` | integer | `u64` | `rdtscp` when the control loop sees that the transfer completed or failed. This is one pass after the recipient got the core. |
| `recovery_point_tsc` | integer | `u64` | Offline-derived post-release recovery point. Sentinel `u64::MAX` = `HARVEST_RECOVERY_PENDING` / not observed / not applicable yet. It is not a failure while the donor is still intentionally loaning cores. |
| `donor_vm_id` | integer | `u32` | Donor VM. `u32::MAX` means no donor; a wake from the free pool emits no `harvest_event`. |
| `recipient_vm_id` | integer | `u32` | Recipient VM. |
| `donor_throughput_pre` | integer | `u32` | Pre-harvest throughput baseline (domain-specific unit). |
| `donor_throughput_post` | integer | `u32` | Post-harvest throughput sample. |
| `stall_count` | integer | `u32` | Stranded-work count. Always 0 with forced preemption; may be > 0 in a [cooperative-only](cooperative-only-ablation.md) build. |
| `donor_throughput_during` | array[integer] | `[u32; 8]` | 8 during-harvest samples at ~125 µs cadence (1 ms total window). |
| `cores_transferred` | integer | `u8` | Number of cores reassigned (0 under failure). |
| `mechanism` | string | `u8` | How the core was freed: `"preemption"` (default) or `"donation"` (`harvest-mechanism-donation` builds). Added in version 2. |
| `failure_reason` | string | — | Why the transfer failed, for example `kflux_stage_wake_rejected`. Absent on successful transfers. |

Failure events (no core transferred) are distinguished by `cores_transferred: 0` + `recovery_point_tsc: 18446744073709551615`. Successful transfers may also carry the sentinel until offline analysis derives a post-release recovery point from workload metrics and allocation snapshots.

### 3.2 `timing_point` (reserved)

Reserved for fine-grained primitive-phase timing. **Nothing emits it yet.** The Rust struct and closed phase enum live behind the Cargo feature `timing-emit` (default off) in `hyperflux-common/src/telemetry.rs`.

| Field | JSON type | Rust type | Notes |
|-------|-----------|-----------|-------|
| `kind` | string | — | Always `"timing_point"`. |
| `schema_version` | integer | `u32` | |
| `phase` | string | enum | Closed set: `activate`, `park_request`, `park_ack`, `deactivate`, `full_transfer`, `dataplane_loop`, `forced_preempt_entry`, `forced_preempt_exit`. |
| `rdtsc_start` | integer | `u64` | |
| `rdtsc_end` | integer | `u64` | |
| `cpu_id` | integer | `u32` | Host CPU the phase ran on. |
| `vcpu_id` | integer | `u32` | Guest vCPU participant. |

Adding a new `phase` value is a schema_version bump (see §4).

### 3.3 `workload_metric`

One record per request, query or work unit, written by the workload drivers.

| Field | JSON type | Notes |
|-------|-----------|-------|
| `kind` | string | Always `"workload_metric"`. |
| `schema_version` | integer | |
| `rdtsc_at_emit` | integer | Host TSC at emission; 0 when the driver does not sample it. |
| `target` | string | Workload label, e.g. `"lc_a"`, `"q1"`, `"x264_be"`. |
| `query_id` | integer | Request or query ID; 0 where the workload does not echo one. |
| `rtt_ns` | integer | Round-trip time measured by the driver. |
| `submit_tsc` | integer | Submission time. |
| `exec_start_tsc` | integer | Guest TSC when the work started. |
| `exec_end_tsc` | integer | Guest TSC when the work finished. |
| `reply_tsc` | integer | Guest TSC when the reply was sent. |

`submit_tsc` is a host or a guest stamp depending on the workload; the mapping is
documented in `eval/scenarios/src/workloads/lc.rs`. Host and guest TSCs are
different clocks and must not be subtracted.

### 3.4 `system_state_sample` (reserved)

A coarse host and guest state snapshot. **Nothing emits it yet.**

| Field | JSON type | Notes |
|-------|-----------|-------|
| `kind` | string | Always `"system_state_sample"`. |
| `schema_version` | integer | |
| `rdtsc_at_emit` | integer | |
| `active_vcpu_count` | integer | Across all managed VMs. |
| `loaded_donor_count` | integer | |
| `run_queue_depths` | array[integer] | Per-VM or per-vCPU depth snapshot. |

### 3.5 `allocation_snapshot`

Periodic host-side VM allocation residency sample emitted by Fluxion's dataplane. Harvest events answer that a transfer happened; allocation snapshots answer what core count each VM actually resided on over time, which is the right signal for explaining LC latency and BE throughput.

| Field | JSON type | Notes |
|-------|-----------|-------|
| `kind` | string | Always `"allocation_snapshot"`. |
| `schema_version` | integer | Current allocation snapshot schema: `2`. |
| `rdtsc_at_emit` | integer | Host TSC at emission. |
| `vm_id` | integer | Fluxion VM id. |
| `priority` | string | `"latency_critical"` or `"best_effort"`. |
| `status` | string | Fluxion lifecycle status at the sample. |
| `startup_pending` | boolean | True when the VM is armed but waiting for first scheduler admission. |
| `guaranteed_cores` | integer | Host-side reservation/floor. |
| `num_vcpus` | integer | VM vCPU width / elastic ceiling. |
| `active_core_count` | integer | Count of vCPUs in `Active(core)` state. |
| `active_core_ids` | array[integer] | Physical core ids assigned to active vCPUs. |
| `dormant_vcpu_count` | integer | vCPUs not currently assigned a core. |
| `yielded_vcpu_count` | integer | vCPUs waiting after voluntary yield. |
| `parked_vcpu_count` | integer | vCPUs parked after host reclaim acknowledgement. |
| `parking_vcpu_count` | integer | vCPUs in the in-flight parking transition. |
| `total_runqueue_depth` | integer | Sum of guest-published runqueue depth across vCPUs. |
| `avg_queue_delay_ns` | integer | Queue-delay signal averaged over active vCPUs. |
| `max_queue_delay_ns` | integer | Current oldest-ready max queue-delay signal across active vCPUs. |
| `max_inactive_queue_delay_ns` | integer or null | Maximum coherent delay that the guest wrote when it last changed the queues of an inactive vCPU; null when any vCPU timing sample is unavailable. Scheduling also uses the delay that the host computes, which grows while a thread waits. |

### 3.6 `policy_snapshot`

Cumulative counters of Fluxion's core-allocation decisions, such as grants, and
moves blocked by the cooldown or the minimum hold time. `PolicySnapshot` in
`hyperflux-common/src/telemetry.rs` lists the fields; their names match the JSON
keys.

### 3.7 `runtime_transfer` and `runtime_transfer_collection`

Optional records of when the recipient guest resumes after a transfer. See
[runtime-transfer telemetry](runtime-transfer-telemetry.md).

---

## 4. Extensibility rules

1. **Additive-only within a `schema_version`.** New fields MAY be added to existing record kinds; analyzers MUST ignore unknown fields.
2. **Breaking changes bump `schema_version`.** Field rename, field removal, type change, or semantic change all require a bump.
3. **New `timing_point::phase` values bump the schema.** The `phase` enum is closed; adding a value is a breaking change for pre-existing analyzers.
4. **New record kinds are additive-only** iff the discriminator is new. Analyzers MUST filter on `kind` before parsing.

---

## 5. Reference to Rust struct layout pins

The `harvest_event` JSON representation MUST preserve the Rust `HarvestEvent` field names verbatim. Any rename in the Rust struct is automatically a schema_version bump, and the existing layout-pin tests in `hyperflux-common/tests/telemetry_layout.rs` MUST be updated in the same commit. Those tests assert offset, alignment, and size invariants on the `HarvestEvent` struct; they are the authoritative layout source.

---

## 6. Example

A two-record excerpt (one record per line, blank lines shown only for readability in this doc):

```json
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":12345678,"harvest_id":7,"harvest_start_tsc":12345000,"harvest_end_tsc":12345600,"recovery_point_tsc":12345700,"donor_vm_id":3,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":950,"stall_count":0,"donor_throughput_during":[1150,1100,1050,1000,980,970,965,960],"cores_transferred":1,"mechanism":"preemption"}

{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":12348000,"target":"lc_a","query_id":42,"rtt_ns":1210000,"submit_tsc":12340000,"exec_start_tsc":12341000,"exec_end_tsc":12347000,"reply_tsc":12347100}
```

---

## 7. Serialization notes

- The `reserved` padding in `HarvestEvent` is excluded: it has no analytical
  value and would tie readers to the struct's layout.
- The common `schema_version` and the struct's own field are one JSON key.
- `recovery_point_tsc` is derived offline, after the borrowed core returns. The
  sentinel does not mean the donor failed while the recipient still holds it.
