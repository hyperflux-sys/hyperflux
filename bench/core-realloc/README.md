# core-realloc benchmark

> **Status: planned** — implementation pending.

Measures the latency for the fluxion orchestrator to reallocate vCPUs from one
VM to another in response to a demand signal.

## What it will measure

- Time from a `park` request on VM A to a successful `wake` on VM B using the
  freed physical core.
- Distribution of reallocation latency under varying numbers of competing VMs.
- Throughput: reallocation events per second at saturation.

## Planned setup

Two or more VMs are created with overlapping core budgets. One VM idles while
the other generates a wake request. The benchmark measures the round-trip from
park acknowledgement on the donor VM to the first instruction executed on the
recipient vCPU.

## Related

- [`park-wake/`](../park-wake/README.md) — measures the lower-level park/wake
  mechanism in isolation, without cross-VM competition.
