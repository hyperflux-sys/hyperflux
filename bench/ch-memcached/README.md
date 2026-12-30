# Cloud Hypervisor memcached baseline

This runner boots the same Linux memcached guest payload used by
`bench/fc-memcached`, but launches it with Cloud Hypervisor.

## Network modes

- `CH_NET_MODE=tap`: regular virtio-net over a host TAP device.
- `CH_NET_MODE=vhost-user-net`: Cloud Hypervisor `--net vhost_user=true`
  connected to the vendored `vhost_user_net` backend. This mode enables shared
  memory and uses hugepages by default for the higher-throughput host/guest
  path.

Examples:

```bash
bench/ch-memcached/run.sh

CH_NET_MODE=tap bench/ch-memcached/run.sh

CH_NET_MODE=vhost-user-net bench/ch-memcached/run.sh
```

The mini-colocation dispatcher exposes the same switch:

```bash
bench/mini-colocation/run.sh --mode ch-alone --lc memcached \
  --rate 32000 --duration 30 --ch-net-mode tap

bench/mini-colocation/run.sh --mode ch-alone --lc memcached \
  --rate 32000 --duration 30 --ch-net-mode vhost-user-net
```

## Useful knobs

- `MEMCACHED_SERVER=stock|ours`: stock memcached (default), or the server of the
  HyperFlux guest. `MEMCACHED_SERVER_MODEL=thread|epoll` sets how ours handles
  connections.
- `CH_BIN`: Cloud Hypervisor binary. Defaults to the vendored release build if
  present, then `cloud-hypervisor` in `PATH`.
- `CH_VHOST_USER_NET_BIN`: vhost-user-net backend binary. Defaults to the
  vendored `vhost_user_net` release build when needed.
- `CH_KERNEL`: guest kernel. Defaults to
  `bench/firecracker-assets/vmlinux-memcached-timing`.
- `CH_VCPUS`, `CH_CORES`, `CH_VCPU_CORES`, `CH_SERVICE_CORES`: VM shape and
  host affinity.
- `CH_NET_QUEUES`, `CH_NET_QUEUE_SIZE`: virtio-net queue shape. The TAP mode
  defaults to two queues; vhost-user-net defaults to one queue pair per vCPU
  and queue size 1024.
- `CH_VHOST_HUGEPAGES=1`: back a vhost-user-net guest with 2 MiB pages, which the
  host must have reserved. Off by default, as for the other baselines.
- `TAP_TUNING_PRESET=frozen|stock|custom`: TAP qdisc/offload preset. The
  default is `stock`; use `frozen` when you want Firecracker-style qdisc/offload
  controls for reproducibility.
