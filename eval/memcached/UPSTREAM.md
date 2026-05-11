# Upstream Memcached Provenance

This directory owns the shared memcached workload generator and Linux-baseline build helpers. The upstream source checkout remains in `deps/memcached` and must not be patched in place.

## Pinned Source

- Repository: `https://github.com/memcached/memcached.git`
- Version: `1.6.41`
- Commit: `3824603965ecbd38e552a725dbfc4ff38ab40cb2`
- Local path: `deps/memcached`

## Build Policy

- Use `eval/memcached/scripts/build-upstream-static.sh` to copy the upstream checkout into ignored build output before running autotools.
- Do not modify files under `deps/memcached`.
- If a patch becomes unavoidable, store it under `eval/memcached/patches/` with a short rationale and apply it to the copied build tree only.

## Comparison Contract

Linux upstream memcached and `hyperflux/apps/memcached_hyperflux` are both driven by `eval/memcached/src/bin/memcached-driver.rs`. Backend labels are metadata only; request generation, key distribution, YCSB mix, warmup, pacing, and output schema must remain identical.
