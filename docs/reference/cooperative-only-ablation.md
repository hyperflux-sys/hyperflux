# Cooperative-only build

## 1. Purpose

HyperFlux can take a core back from a guest that never yields, by injecting a
forced-preempt interrupt. The `cooperative-only` Cargo feature turns that off
and changes nothing else, so a comparison between the two builds isolates the
effect of forced preemption. The resulting system can only reclaim a core when
the guest reaches a yield point on its own.

## 2. What changes

Disabled:

- Forced-preempt interrupt injection by the host.
- The guest's handling of the forced-preempt vector.
- The host's deadline for a park request. The default build stops a vCPU that
  does not park within 10 ms. This build stops one only when its VM shuts down,
  so the transfer stays pending until the guest yields.

Unchanged: the cooperative park path, telemetry, the shared-memory ABI, the
kFlux and affinity backends, and stranded-wake recovery.

## 3. Where it is disabled

### 3.1 Host: interrupt injection

`request_forced_park` and `publish_forced_park` in
`hyperflux/fluxion/src/managed_vm.rs` still send the cooperative `ParkRequest`
but do not queue the forced-preempt interrupt.

### 3.2 Host: park deadline

When the guest has not parked by the deadline, `poll_pending_grants` in
`hyperflux/fluxion/src/dataplane.rs` records one failed `harvest_event` with the
reason `cooperative_only_forced_preempt_disabled`, `cores_transferred: 0` and the
pending sentinel in `recovery_point_tsc`. The transfer itself stays pending: the
recipient vCPU keeps waiting for that core and gets it if the donor parks later.
No success is recorded for it.

### 3.3 Guest: interrupt handler

FluxOS keeps the vector in its IDT but installs a handler that only executes
`iretq` (`hyperflux/hyperflux-fluxos/src/interrupts.rs`). A stray interrupt is
harmless and never reaches the scheduler.

## 4. Building

The feature is off by default and fixed at build time. From `hyperflux/`:

```bash
cargo build --release --features cooperative-only
```

`hyperflux-vmm/build.rs` passes the feature on to the FluxOS guest build.
`hyperflux-common` and `hf-ctl` declare it as a no-op so that the workspace-level
command works.

## 5. Expected failure modes

These outcomes are the point of the build, not bugs:

| Donor workload | Outcome with `cooperative-only` |
| --- | --- |
| Yields regularly, such as TPC-H Q1/Q6 between row groups | The core is reclaimed, as in the default build |
| Yields, but lock contention stretches the gaps | The core is reclaimed, with a longer tail |
| Compute-bound and never yields | A failure is recorded at the deadline and the recipient keeps waiting |
| Holds a lock and never yields | A failure is recorded at the deadline and the recipient keeps waiting; siblings waiting on the lock cannot progress |

The guest programs `adversarial_donor_compute` and
`adversarial_donor_lock_holding` in `hyperflux/hyperflux-guest-apps/examples/`
exercise the last two rows.

## 6. Tests

`test_adversarial_donor_*` in `hyperflux/fluxion/tests/dataplane_tests.rs` covers
both donors in both builds. The `cooperative_only` tests compile only with the
feature. From `hyperflux/`:

```bash
cargo test -p fluxion --features testing,cooperative-only test_adversarial_donor -- --test-threads=1
```
