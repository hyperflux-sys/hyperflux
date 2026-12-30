# Our memcached server

A memcached server for FluxOS guests and for Linux. It implements the part of
memcached's binary protocol that our benchmarks use: `GET`, `SET`, `DELETE`, `NOOP`
and `QUIT`, without expiration.

The same server on every system makes it possible to compare the systems alone.
HyperFlux next to stock memcached on another system measures two differences at
once, the system and the server.

| Crate | Content | Used by |
| --- | --- | --- |
| `memcached-common` | binary protocol, configuration, workload | servers, load generators |
| `memcached-server` | item store, protocol handling, the loop that serves a connection | both servers |
| `memcached-hyperflux` | FluxOS sockets, locks, clock and startup; the guest's load generator | HyperFlux guest |
| `memcached-linux` | the same for Linux, without a load generator | Linux systems |

`memcached-server` has no operating system in it. A program supplies its mutex and
clock through the `Platform` trait.

## What still differs

- **Threads:** each connection has a uThread on FluxOS and a kernel thread on Linux.
  `memcached-linux --model epoll` instead shares the connections between a fixed
  number of threads, to check that threads are not a handicap there.
- **Locks:** FluxOS mutexes on FluxOS, and `std` mutexes on Linux.
- **Compiler target:** the FluxOS target has no SSE; the Linux target does. The
  compiler can use it to copy and compare memory.
- **Arrival time:** the kernel records it on Linux, as for stock memcached. FluxOS
  has it when the receive call returns, so `server_rx_ready_*` does not mean the
  same on both. Compare the latency that the client measures.

Both build with the same Cargo profile, start with the same store configuration, and
turn off Nagle's algorithm.

## Tests

```bash
cargo test --target x86_64-unknown-linux-gnu \
  -p memcached-common -p memcached-server -p memcached-linux
```
