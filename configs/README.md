# Experiment Configs

This directory is the canonical home for experiment configuration checked into
the repo.

- `hyperflux/`: Fluxion / `hf-ctl` VM launch TOMLs.
- `memcached/`: memcached guest/server configuration consumed through
  `attached_dirs`, including the HyperFlux guest loadgen config used by the
  two-VM local-switch benchmark.
- `x264/`: x264 best-effort encode server configuration consumed through
  `attached_dirs` by the HyperFlux guest.

Paths inside checked-in TOMLs are resolved relative to the TOML file's own
directory by `hf-ctl run --config`. CLI path arguments still use normal
shell/current-working-directory semantics.

Networking defaults to disabled. Any networked HyperFlux workload config should
include an explicit Packet `[net]` block with IPv4/netmask/gateway/MAC identity.

Keep generated benchmark outputs under `results/`, not here.
