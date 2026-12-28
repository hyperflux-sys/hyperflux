# Scenario Schema (v1) — `eval/scenarios/*.json`

Read by the scenario runner in `eval/scenarios/`. Runs write the
records described in [telemetry-format.md](telemetry-format.md).

A scenario JSON describes one invocation of a multi-VM colocation experiment: workload roles, load shape, telemetry output paths, and actuation-mode defaults. The runner (`cargo run -p eval-scenarios --bin colocation-runner -- --config <path>`) reads this file, starts a Fluxion daemon in-process, boots the listed VMs, drives them for `duration_s` seconds, and snapshots everything into `snapshot_root/<YYYYMMDDTHHMMSSZ>/`.

---

## Top-level fields

| Field | Type | Required | Description |
|---|---|---|---|
| `schema_version` | integer | yes | Must be `1` for this schema. Bumping is an additive-breaking event — old parsers reject new versions. |
| `name` | string | yes | Slug-like identifier (e.g. `"colocation-canonical"`). Used in snapshot directory naming and manifest metadata. |
| `description` | string | yes | Free-text rationale. Appears in `manifest.json` under `experiment_config`. Write this for the reader who inherits this scenario a year later. |
| `duration_s` | integer | yes | Wall-clock seconds for workload driving. Should equal `t_low_pre_s + t_burst_s + t_low_post_s + t_tail_s` when load shape is `step_function`. Scenario runner enforces this. |
| `actuation_mode` | `"affinity"` \| `"kflux"` | yes | Default actuation mode. Overridable on the command line via `--actuation`. |
| `lc_pattern` | `"a"` \| `"b"` \| `"c"` | yes | Default LC workload pattern. `a` = one worker thread per connection, `b` = worker pool, `c` = pipelined spawn-per-request. Overridable via `--lc-pattern`. |
| `snapshot_root` | string path | yes | Directory under which the snapshot subdirectory is created. Relative to repo root. |
| `vms` | array of VmConfig | yes | One entry per VM. Length ≥ 1. No duplicate `id`s. |
| `telemetry` | TelemetryConfig | yes | Output file conventions. |

---

## `VmConfig`

Shared fields (all VMs):

| Field | Type | Required | Description |
|---|---|---|---|
| `id` | string | yes | VM identifier within this scenario. Appears in harvest events and workload metrics. Keep short (e.g., `"lc"`, `"be"`, `"adv"`). |
| `role` | `"latency_critical"` \| `"best_effort"` | yes | Harvest policy input. Donors are always `best_effort`. Recipients are `latency_critical`. Pre-harvest baselines are computed per role. |
| `vcpus_max` | integer | yes | Upper bound on active vCPUs for this VM. Fluxion may run with fewer; this is the ceiling. |
| `memory_mb` | integer | yes | VM memory in MB. Must fit within the FluxOS hybrid 2MB/4KB PT geometry. |
| `guaranteed_cores` | integer | no | Minimum core reservation for this VM. If omitted, LC defaults to `vcpus_max` and BE defaults to `0` at daemon plumbing time. Canonical benchmarks should set it explicitly. |
| `guest_elf` | string path | no | Static guest ELF for this VM. Relative paths resolve from the repo root. Mutually exclusive with `hyperflux_config` and `guest_elf_by_lc_pattern`. |
| `guest_elf_by_lc_pattern` | object map `{ "a"|"b"|"c": string path }` | no | Pattern-selected guest ELF map for LC benchmarks whose guest binary changes with `--lc-pattern`. Canonical LC microservice scenarios include all three entries so matrix overrides cannot boot the wrong guest. |
| `attached_dirs` | array of `{label, host_path}` | no | Static host directories attached to the guest. Relative paths resolve from the repo root. Dynamic workload attachments, such as TPC-H data, may still be supplied by the adapter and are merged at boot. |
| `env` | object map `{ string: string }` | no | Guest boot environment for this VM. Packet benchmark runs automatically use `HYPERFLUX_PACKET_SOFTIRQ_WORKERS=1` and `HYPERFLUX_PACKET_APP_MISS_KICKS=0`. Use this field only for explicit runtime gates or diagnostic opt-outs such as the inline polling fallback. The external runner also supports `COLOCATION_GUEST_ENV=KEY=VALUE,...` for temporary A/B overlays. |
| `hyperflux_config` | string path | no | Explicit opt-in import of a HyperFlux VM TOML for ad hoc runs. Mutually exclusive with `guest_elf`, `guest_elf_by_lc_pattern`, and `attached_dirs`; imported values are checked against `role`, `vcpus_max`, `memory_mb`, and `guaranteed_cores` before boot. |
| `workload` | `"lc_microservice"` \| `"memcached_lc"` \| `"webserver_lc"` \| `"tpch_continuous"` \| `"x264_be"` \| `"adversarial_donor"` | yes | Workload discriminator. Each has its own adapter under `eval/scenarios/src/workloads/`. |

### `workload == "lc_microservice"`

| Field | Type | Required | Description |
|---|---|---|---|
| `compute_us` | integer | yes | Synthetic per-request compute in microseconds. Valid range: 500–5000. |
| `slo_p99_us` | integer | yes | p99 latency SLO, kept with the scenario for analysis. The runner does not act on it. Convention: `5 × compute_us`. |
| `load` | LoadConfig | yes | Arrival-process shape. See below. |

### `workload == "memcached_lc"`

| Field | Type | Required | Description |
|---|---|---|---|
| `profile` | `"ycsb-a"` \| `"ycsb-b"` \| `"ycsb-c"` | no | Operation mix. Defaults to YCSB-B. |
| `keyspace` | integer | no | Number of deterministic keys. Defaults to 100,000. |
| `value_bytes` | integer | no | Fixed value size. Defaults to 256. |
| `cache_mb` | integer | no | Cache-size metadata for the shared driver summary. Canonical scenarios set 64 and attach a matching `run.cfg`. |
| `driver_concurrency` | integer | no | Host-side client connections. |
| `pipeline_window_per_connection` | integer | no | Outstanding binary-protocol requests per connection. Canonical latency runs use 1. |
| `warmup_ops` | integer | no | `0` means warm the full keyspace in the shared memcached generator. |
| `seed` | integer | no | Workload-generation seed. |
| `load` | LoadConfig | no | Arrival-process shape. Defaults to Poisson 10k QPS if omitted. |

### `workload == "tpch_continuous"`

| Field | Type | Required | Description |
|---|---|---|---|
| `mode` | `"partition_scan"` \| `"query_barrier"` | no | Continuous Q1 guest shape. Omitted defaults to `partition_scan` (`tpch_q1_continuous`, one metric per completed worker partition scan). `query_barrier` selects `tpch_q1_continuous_query`, which emits one metric only after all Q1 worker partitions finish and worker 0 merges the full query result. |
| `queries` | array of `"q1"` \| `"q6"` | yes | Which queries to run. Non-empty. |
| `sf` | float | yes | TPC-H scale factor. Canonical values: `1.0` (SF-1, ~228 MB), `0.01` (SF-0.01, ~10 MB for short variants). |
| `dataset_dir_override` | string path or `null` | yes | Override for `TPCH_DATASET_DIR`. `null` = read environment. |

### `workload == "x264_be"`

Closed-loop best-effort encoder donor. The adapter boots `x264_hyperflux`,
generates a `config/run.cfg` attachment, runs the shared `eval/x264` driver
against TCP port 9095, and emits `workload_metric` rows with
`target = "x264_be"`.

| Field | Type | Required | Description |
|---|---|---|---|
| `width` | integer | no | Encoded frame width. Defaults to 352. |
| `height` | integer | no | Encoded frame height. Defaults to 288. |
| `frames` | integer | no | Frames per closed-loop request. Defaults to 8. |
| `qp` | integer | no | Quantization parameter. Defaults to 26. |
| `search_range` | integer | no | Integer-pel motion-search range. Defaults to 16. |
| `connections` | integer | no | Host-side closed-loop connections. Defaults to 4. |
| `workers` | integer | no | Guest worker uThreads per request. Defaults to 8 for the mini-colocation harness. |
| `seed` | integer | no | Deterministic frame-content seed. Defaults to 1. |
| `max_connections` | integer | no | Connections that can be open at the same time; the guest closes any more. Must be at least `connections + 1` to leave room for readiness probing. Defaults to 4096. |

### `workload == "adversarial_donor"`

| Field | Type | Required | Description |
|---|---|---|---|
| `variant` | `"compute_bound"` \| `"lock_holding"` | yes | Adversarial donor variant. `compute_bound` = single uThread multiplicative-hash hot loop; `lock_holding` = 2 uThreads contending on Mutex<u64> held `LOCK_HOLD_CYCLES` per acquire. |

Adversarial VMs have **no TCP workload-metric emission** — harvest events from the host dataplane attribute their impact. Post-processing keys on `donor_vm_id` matching the adversarial VM ID.

---

## `LoadConfig` (`lc_microservice` and `memcached_lc`)

### Common

| Field | Type | Required | Description |
|---|---|---|---|
| `shape` | `"step_function"` \| `"poisson"` | yes | Load shape. |
| `seed` | integer | yes | PRNG seed for interval generation. Reproducibility across runs. |

### `shape == "step_function"`

| Field | Type | Required | Description |
|---|---|---|---|
| `rate_low_qps` | float | yes | Baseline offered load in queries per second. |
| `rate_high_qps` | float | yes | Burst offered load in queries per second. Must be > `rate_low_qps`. |
| `t_low_pre_s` | integer | yes | Pre-burst baseline duration in seconds. |
| `t_burst_s` | integer | yes | Burst duration in seconds. |
| `t_low_post_s` | integer | yes | Post-burst baseline duration in seconds. The deriver measures donor recovery inside this window, starting once allocation snapshots show donor cores have flowed back. |
| `t_tail_s` | integer | yes | Extra baseline tail in seconds (late-stage snapshot). |

**Invariant:** `t_low_pre_s + t_burst_s + t_low_post_s + t_tail_s` must equal the top-level `duration_s`. Scenario runner rejects mismatches.

### `shape == "poisson"`

| Field | Type | Required | Description |
|---|---|---|---|
| `mean_qps` | float | yes | Mean arrival rate (exponentially distributed inter-arrival times). |

Poisson is the sensitivity variant — use it where stochastic arrival matters. The canonical scenarios use step functions instead, which give a cleaner pressure release and post-core-return recovery measurement.

---

## `TelemetryConfig`

| Field | Type | Required | Description |
|---|---|---|---|
| `file_name` | string | yes | Filename under snapshot dir's `raw/`. Convention: `"telemetry.jsonl"`. |
| `emit_workload_metrics` | bool | yes | If `false`, workload adapters skip `WorkloadMetric` emission. Useful for telemetry-overhead sensitivity runs. |
| `emit_harvest_events` | bool | yes | If `false`, runner does not wire a `HarvestSink` into the dataplane. Useful for baseline runs that need no harvest records. |

Records emitted by the runner:
- `kind: "workload_metric"` — per-request/per-query, from each workload adapter (see [telemetry-format.md](telemetry-format.md#33-workload_metric)).
- `kind: "harvest_event"` — per-reallocation, from Fluxion dataplane (see [telemetry-format.md](telemetry-format.md#31-harvest_event)).

---

## Reserved and out-of-scope fields

- **Sweep parameters** (multiple values for a single field in one invocation) — not supported in v1. Use a shell script.
- **Mid-run reconfiguration** — not supported. One scenario = one VM lifecycle.
- **Multi-host** — scenario is single-host only.
- **Custom HarvestSink type** — always `JsonlSink` pointing at `raw/<file_name>`.

---

## Validation rules (enforced by the runner)

1. `schema_version == 1`
2. `duration_s > 0`
3. For `step_function` loads: `duration_s == sum(t_low_pre_s, t_burst_s, t_low_post_s, t_tail_s)`
4. For `step_function` loads: `rate_high_qps > rate_low_qps`
5. `vms` is non-empty, `vms[*].id` is unique
6. At least one `latency_critical` VM per scenario
7. All VM memory sizes are multiples of 2 MB (aligns with hybrid PT geometry above the 4 MB boundary)
8. For `tpch_continuous`: `sf` is in `{0.01, 0.1, 1.0}` (the datasets that `eval/tpch/scripts/gen-dataset.sh` writes to `eval/tpch/dataset/`)
9. `tpch_continuous` and `x264_be` are best-effort-only closed-loop donor workloads.
10. `guaranteed_cores`, when set, is at most `vcpus_max`
11. The guaranteed cores of all VMs together fit in the managed cores

Violations exit the runner nonzero with a specific error pointing at the offending JSON key path.

---

## Example scenarios in the repo

- `eval/scenarios/colocation-canonical.json` — canonical colocation scenario, 120s, Pattern A default.
- `eval/scenarios/colocation-canonical-short.json` — short variant for `just test live` regression, 30s.
- `eval/scenarios/colocation-canonical-short-query.json` — short variant using the experimental semantic Q1 query-barrier donor.
- `eval/scenarios/tpch-smoke.json` — single-VM config for the standalone `tpch-driver` binary. It does not use this schema.
