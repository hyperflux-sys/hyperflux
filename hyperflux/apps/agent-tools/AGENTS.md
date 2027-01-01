# Tools for agents

Each program here runs in a VM of its own and offers tools to agents on other
machines. `tool-server` is the part that they share: it speaks the
[Model Context Protocol](https://modelcontextprotocol.io) over HTTP at `/mcp`, so an
agent needs only the address of the VM. It is built on
[rmcp](https://github.com/modelcontextprotocol/rust-sdk) and
[axum](https://github.com/tokio-rs/axum). The tools are ordinary functions that block;
they run on threads of their own, so that they do not stop the server.

| Program | Tools | Built on |
| --- | --- | --- |
| `code-search` | `search_code`, `find_files` and `read_file`, for the directories that are attached to the VM | [ripgrep's libraries](https://github.com/BurntSushi/ripgrep/tree/master/crates) |
| `code-definitions` | `find_definitions` and `outline_file`, for the same directories, in C, C++, Go, Java, JavaScript, Python, Rust and TypeScript | [tree-sitter](https://github.com/tree-sitter/tree-sitter) |
| `json-query` | `query_json`: runs a jq filter on JSON text, or on JSON files in the same directories | [jaq](https://github.com/01mf02/jaq) |

[`demo/agent-tools`](../../../demo/agent-tools/README.md) starts all of them and connects an
agent.

They are ordinary Rust programs for the [FluxOS standard library](../../fluxos-std/AGENTS.md),
which has to be built first:

```bash
rustup component add rust-src
hyperflux/fluxos-std/build.sh
cd hyperflux/apps/agent-tools && cargo build --release
```

`Cargo.toml` takes `mio`, `socket2` and `tokio` from repositories with changes for FluxOS.
These are still private, so building needs access to them. If Cargo cannot log in although
`git` can, set `CARGO_NET_GIT_FETCH_WITH_CLI=true`.

They also run on Linux, where they listen on the loopback address only. That is how
their tests run, without a VM:

```bash
cd hyperflux/apps/agent-tools
cargo test --target x86_64-unknown-linux-gnu
PORT=8080 cargo run --target x86_64-unknown-linux-gnu --bin json-query
```

`source-files` lists the files of a directory and works on many of them at once. Tests
use its feature `testing`.
`code-search` should find what ripgrep finds. To compare them in a directory that has no
other Git repositories inside, with `rg` installed:

```bash
COMPARE_WITH_RIPGREP=DIRECTORY cargo test --release --target x86_64-unknown-linux-gnu \
  ripgrep -- --ignored
```

`code-definitions` contains C code; see how [the standard library](../../fluxos-std/AGENTS.md#packages-with-c-code)
compiles it. The files in its `queries/` say what a definition is in each language. The
parser does not expand macros, so it misses some definitions that macros hide.

## Rules for a tool

- It must not change anything. The server tells agents so, and they rely on it when
  they call tools without asking, several at a time.
- Whatever a caller sends must not end the program, because that ends the VM for all
  other callers. A stack that overflows does: threads have stacks of 1 MB
  (`FLUXOS_THREAD_STACK_KB` in `.cargo/config.toml`), so limit how deep the input of a
  recursive library can nest. Running out of memory does too, so limit what one call can
  use, and what all calls use together with `tool_server::Limit`.
  At most 16 calls run at the same time. The limits here are for a VM with 1 GB.
- A thread that computes keeps its vCPU for its time slice. In a long loop, call
  `std::thread::yield_now()` if other callers should not wait that long.
- Results are for a model to read. Build them with `tool_server::Output`, which stops
  at a useful length and says that something is missing.
- An error should tell the model what to do differently.

At most 48 connections are open at the same time. One that is not used for two minutes is
closed, so agents have to be ready to make a new one.

There is no authentication and no encryption: anyone who can reach the VM can call its
tools. Use them on a network where that is acceptable.
