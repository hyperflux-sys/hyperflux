# eval/tpch — TPC-H Dataset, Apps, and Driver

Produces column-oriented binary files for the 7 `lineitem` fields that TPC-H Q1
and Q6 read. Other queries are not supported.

---

## Quick start

```bash
# Build
cargo build --manifest-path eval/tpch/Cargo.toml

# Generate 1 000 dummy rows (smoke / CI)
cargo run --manifest-path eval/tpch/Cargo.toml -- \
  --mode dummy --rows 1000 --out /tmp/tpch-smoke

# Generate SF-1 dummy rows (~6 000 000 rows)
cargo run --manifest-path eval/tpch/Cargo.toml -- \
  --mode dummy --rows 6000000 --out eval/tpch/dataset/sf-1-dummy

# Run tests
cargo test --manifest-path eval/tpch/Cargo.toml
```

---

## Q1 app layout

The Q1 implementation is split so FluxOS and Linux/Firecracker share the same
kernel and wire protocol:

| Path | Purpose |
|------|---------|
| `tpch-q1-common/` | no_std shared Q1 scan kernel, partitioning, reduction, and TCP request/reply layout |
| `src/fluxos/q1_runtime.rs` | FluxOS dataset loading plus movable-uThread fan-out |
| `src/fluxos/q1_server.rs` | FluxOS TCP server implementation used by the `tpch_q1` guest crate |
| `src/bin/tpch_q1_firecracker.rs` | Linux/Firecracker TCP server using std filesystem, std TCP, and std threads |
| `src/bin/driver.rs` | Host load generator for fixed-iteration or target-RPS Poisson arrivals |

Both FluxOS and Linux/Firecracker Q1 servers run one request by spawning one
worker per configured/max vCPU, partitioning the dataset across those workers,
reducing the partial aggregates, and returning the same 264-byte Q1 reply.
Only the system APIs differ: FluxOS uses `attached_dir`, Packet TCP, TSC, and
movable uThreads; Linux/Firecracker uses files, std TCP, TSC, and std threads.

### Linux/Firecracker Q1 server

```bash
cargo run --manifest-path eval/tpch/Cargo.toml --release \
  --bin tpch-q1-firecracker -- \
  --dataset eval/tpch/dataset/sf-0.01 \
  --listen 0.0.0.0:9091 \
  --workers 8
```

### Target-RPS driver

```bash
cargo run --manifest-path eval/tpch/Cargo.toml --release \
  --bin tpch-driver -- \
  --scenario eval/scenarios/tpch-smoke.json \
  --rate-rps 100 \
  --duration-sec 30 \
  --connections 4 \
  --seed 1 \
  --telemetry-log /tmp/tpch-q1-telemetry.jsonl
```

`--rate-rps` enables open-loop load. The driver samples aggregate inter-arrivals
from an exponential distribution with rate `rate_rps` and dispatches requests
round-robin across persistent TCP connection workers. Without `--rate-rps`, the
driver runs the fixed number of iterations in the scenario JSON.

---

## Generate the dataset

Benchmarks use data from the TPC-H generator, `dbgen`. Its license does not allow
us to include it. Get the version these benchmarks were tested with:

```bash
git clone https://github.com/gregrahn/tpch-kit.git third_party/tpch-kit
git -C third_party/tpch-kit checkout 852ad0a5ee31ebefeed884cea4188781dd9613a3
```

Then build `dbgen` and convert its output with one script:

```bash
eval/tpch/scripts/gen-dataset.sh --sf 0.1    # writes eval/tpch/dataset/sf-0.1
```

| Scale factor | Rows | Used by |
| --- | --- | --- |
| 0.01 | about 60,000 | `bench/fc-tpch`, `bench/hyperflux-tpch` |
| 0.1 | about 600,000 | The colocation and policy experiments |
| 1 | about 6,000,000 | Larger runs; see the limits below |

To use another `dbgen`, run the converter yourself:

```bash
cargo run --release --manifest-path eval/tpch/Cargo.toml --bin tpch-dataset-gen -- \
  --mode dbgen --sf 1 --out eval/tpch/dataset/sf-1 --dbgen-path /path/to/dbgen
```

---

## Output layout

Each run produces the following files under `<OUT-DIR>/`:

| File                   | Type  | Bytes / row | Description                                      |
|------------------------|-------|-------------|--------------------------------------------------|
| `manifest.json`        | JSON  | —           | Row count + column metadata (see below)          |
| `l_returnflag.bin`     | u8[]  | 1           | ASCII byte: `'A'`=65, `'N'`=78, `'R'`=82        |
| `l_linestatus.bin`     | u8[]  | 1           | ASCII byte: `'F'`=70, `'O'`=79                   |
| `l_quantity.bin`       | u64[] | 8           | ×100 scaled; e.g. 23.45 → 2345 (little-endian)  |
| `l_extendedprice.bin`  | u64[] | 8           | ×100 scaled (little-endian)                      |
| `l_discount.bin`       | u64[] | 8           | ×100 scaled (little-endian)                      |
| `l_tax.bin`            | u64[] | 8           | ×100 scaled (little-endian)                      |
| `l_shipdate.bin`       | u32[] | 4           | Days since Unix epoch 1970-01-01 (little-endian) |

### manifest.json example

```json
{
  "rows": 1000,
  "columns": [
    { "name": "l_returnflag",    "dtype": "u8",  "file": "l_returnflag.bin"    },
    { "name": "l_linestatus",    "dtype": "u8",  "file": "l_linestatus.bin"    },
    { "name": "l_quantity",      "dtype": "u64", "file": "l_quantity.bin"      },
    { "name": "l_extendedprice", "dtype": "u64", "file": "l_extendedprice.bin" },
    { "name": "l_discount",      "dtype": "u64", "file": "l_discount.bin"      },
    { "name": "l_tax",           "dtype": "u64", "file": "l_tax.bin"           },
    { "name": "l_shipdate",      "dtype": "u32", "file": "l_shipdate.bin"      }
  ]
}
```

All multi-byte values are **little-endian**. The guest reads them directly via
`core::ptr::read_unaligned` or equivalent after the VMM delivers the dataset via
the attached-directory hypercall (`hyperflux-common/src/attached_dir.rs`).

---

## CLI reference

```
USAGE:
  tpch-dataset-gen --mode dummy  --rows <N>  --out <DIR>
  tpch-dataset-gen --mode dbgen  --sf <N>    --out <DIR> [--dbgen-path <PATH>]

OPTIONS:
  --mode dummy|dbgen   generation mode (required)
  --rows N             row count for dummy mode [default: 1000]
  --sf N               TPC-H scale factor for dbgen mode [default: 1.0]
  --out DIR            output directory (required; created if absent)
  --dbgen-path PATH    path to dbgen binary [default: dbgen on PATH]
  --help, -h           show usage
```

---

## Known limitations

1. **Dummy mode is statistically arbitrary.** Values are generated by a Xorshift64
   PRNG seeded with a fixed constant. The distribution does not match real TPC-H
   selectivity (e.g. returnflag split, shipdate histogram). Use dummy data only
   for smoke tests and micro-benchmarks; use `dbgen` for benchmark results.

2. **dbgen mode requires an external binary.** `dbgen` is not bundled in this repo
   (TPC license). The generator will fail loudly with a clear error message and
   install instructions if `dbgen` is not found.

3. **Only Q1 and Q6.** Only the `lineitem` columns those queries read are generated.

4. **No SF-10+.** FluxOS does not implement disk-backed storage; SF-10 would exceed
   guest heap. SF-1 (~6 M rows, ~228 MB) is the operational maximum.

5. **Generated dataset is gitignored.** Re-run the generator to populate
   `eval/tpch/dataset/`.
