# Cloud Hypervisor x264 baseline

This runner boots the same Linux x264 server payload used by `bench/fc-x264`,
but launches it with Cloud Hypervisor.

## Network modes

- `CH_NET_MODE=tap`: regular virtio-net over a host TAP device.
- `CH_NET_MODE=vhost-user-net`: Cloud Hypervisor `--net vhost_user=true`
  connected to the vendored `vhost_user_net` backend. This mode enables shared
  memory and uses hugepages by default.

Examples:

```bash
bench/ch-x264/run.sh

CH_NET_MODE=tap bench/ch-x264/run.sh

CH_NET_MODE=vhost-user-net bench/ch-x264/run.sh
```

The mini-colocation dispatcher uses this runner for `ch-static`:

```bash
bench/mini-colocation/run.sh --mode ch-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30 --ch-net-mode tap

bench/mini-colocation/run.sh --mode ch-static --lc memcached --be x264 \
  --rate-low 5000 --rate-high 32000 --duration 30 --ch-net-mode vhost-user-net
```

Useful knobs mirror `bench/ch-memcached`: `CH_BIN`, `CH_KERNEL`,
`CH_VCPUS`, `CH_CORES`, `CH_VCPU_CORES`, `CH_SERVICE_CORES`,
`CH_NET_QUEUES`, `CH_NET_QUEUE_SIZE`, `CH_VHOST_HUGEPAGES`,
`TAP_TUNING_PRESET`, and `DRIVER_AFFINITY_CORES`.
