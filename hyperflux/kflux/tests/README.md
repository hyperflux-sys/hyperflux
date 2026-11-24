# Idle dispatch regression tests

Use a disposable VM with at least four online CPUs and a kernel built with
`CONFIG_PROVE_LOCKING`, `CONFIG_PROVE_RCU`, and `CONFIG_DEBUG_ATOMIC_SLEEP`.
Disable MONITOR/MWAIT in the VM CPU model to test the fallback path. Build and
load kFlux against that kernel's headers.

When the VM has no cpuidle driver, `make` in this directory builds an optional
HLT-only fixture. Load `idle_test.ko` before kFlux to exercise shared-memory-only
command notification. This fixture must not replace a physical machine's idle
driver.

Build the userspace probes:

```sh
cc -O2 -Wall -Wextra -pthread -I.. idle_grants.c -o idle_grants
cc -O2 -Wall -Wextra -pthread -I.. replace_pending_grant.c -o replace_pending_grant
```

Run each probe after a fresh kFlux load. Test `idle_grants 1` and
`idle_grants 2` for cross-core and same-core admission, then
`replace_pending_grant` for repeated pending-grant replacement across cores.
Unload kFlux between probes. Repeat without the idle fixture using
`idle_grants 1 notify`, `idle_grants 2 notify`, and
`replace_pending_grant notify` to test the ioctl notification path.

Require successful probe exits, clean kernel diagnostics, `debug_locks: 1` in
`/proc/lockdep_stats`, and successful kFlux unload. The idle fixture's registered
CPU devices hold module references. After unloading kFlux, unregister those
devices before removing the fixture:

```sh
echo 0 > /sys/module/idle_test/parameters/enabled
rmmod idle_test
```

A reference per registered CPU device is expected; it is not a kFlux leak.

## Killed owner

`killed_waiter` checks that SIGKILL releases parked waiters, both straight from
the park and after a signal-only wake has put them back to sleep. It runs on a
physical host too and leaves the host usable if it fails:

```sh
cc -O2 -Wall -Wextra -pthread -I.. killed_waiter.c -o killed_waiter
./killed_waiter 1 2 3
```

Both cases must print `PROBE PASS`, and kFlux must unload afterwards.
