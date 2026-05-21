# x264 Best-Effort Workload

This directory contains the host-side closed-loop driver for the shared x264-like
encode workload. The application implementation lives in `hyperflux/apps/x264`:

- `x264-common`: no_std shared encode kernel and wire protocol
- `x264-hyperflux`: FluxOS TCP server
- `x264-linux`: Linux/Firecracker TCP server

The driver keeps one outstanding encode request per connection, so it models a
best-effort background client rather than an open-loop latency-critical source.

```bash
cargo test --manifest-path eval/x264/Cargo.toml
cargo build --manifest-path eval/x264/Cargo.toml --release
```

Example against a local Linux server:

```bash
cd hyperflux/apps/x264
cargo run -p x264-linux --target x86_64-unknown-linux-gnu -- --addr 127.0.0.1

cargo run --manifest-path eval/x264/Cargo.toml --bin x264-driver -- \
  --addr 127.0.0.1:9095 \
  --duration-sec 10 \
  --connections 4 \
  --backend-label linux \
  --out results/x264-linux
```
