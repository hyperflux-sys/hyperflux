# park-wake benchmark

> **Status: planned** — implementation pending.

Measures the round-trip latency of the park/wake vCPU lifecycle on a single VM.

## What it will measure

- Time from issuing `hf-ctl park --vm V --vcpu C` to the park acknowledgement.
- Time from issuing `hf-ctl wake --vm V --vcpu C --core P` to the first guest
  instruction executed on the woken vCPU.
- Combined round-trip: park → wake on a new physical core.

## Planned setup

A single VM is created with multiple vCPUs. One vCPU is parked and then woken
onto a different physical core in a tight loop. TSC timestamps are taken
immediately before the hf-ctl calls and by the guest at first execution after
wake, giving a host-to-guest latency measurement.

## Related

- [`core-realloc/`](../core-realloc/README.md) — measures cross-VM reallocation
  latency where park/wake contend for physical cores across multiple VMs.
