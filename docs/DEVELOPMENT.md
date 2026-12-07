# Development

Use Linux and the Rust toolchain pinned in `rust-toolchain.toml`. The full
workspace check needs a C11 compiler, Python 3, `pkg-config`, and libfabric
2.7.0 or later development headers for the native OFI provider.
`scripts/test-plugins.sh` uses `cbindgen` 0.29.2 to verify the RPC header. The
published RPC crate includes the checked-in header for C consumers.

The workspace tests require `io_uring` with registered buffers and run without
USB4 hardware or GPU SDKs. Locate symbols with `rg` in the owning crate and use
a focused check during iteration.

```sh
cargo check --locked -p usb4-rdma-core --message-format=short
cargo test --locked -p usb4-rdma-core --quiet
agent-workflow check
```

`agent-workflow check` runs `sh scripts/check.sh` and prints the full log path.
Use `agent-workflow check --stream` for live output.

For the four-rank OFI emulation check, install the [reference MPI stack](MPI.md#build-from-source)
and run `make -C adapters/ofi && sh adapters/ofi/test.sh`.
See the [llama.cpp adapter guide](../adapters/llama-rpc/README.md) for the
`ggml-rpc` fixture.

## Daemon CLI and transport backends

| Profile | Mechanism | Notes |
| --- | --- | --- |
| `usb4` | Readiness polling (`busy_poll=0`) | Keeps endpoint moderation; `200 µs` spin, `100 µs` active probe |
| `uring` | Linux `io_uring` (`busy_poll=0`, `throttling=0`) | Default on Linux; SQPOLL opt-in |
| `usb4-busy-poll` | Kernel busy polling (`busy_poll=1`) | Per-link workers; `500 µs` spin, `50 µs` active probe |
| `emulated` / `emulated-uring` | Unix socket reactor | Software testing (`--emulated-dir` implies `emulated`) |

Requires `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, and `CONFIG_CONFIGFS_FS` (`usb4-rdma-ctl doctor`).

- `serve`, `monitor`, and `bench` fall back to `$USB4_RDMA_SOCKET` when `--socket` / `--rdma-socket` is omitted.
- `serve --pin-cores <bool>` pins `Service` and per-link `ThreadedLink` workers onto distinct primary L3/CCD physical cores (defaults `true` for `usb4` and `usb4-busy-poll`).
- `bench --inflight <N>` pipelines `1..=32` concurrent one-sided `RDMA_WRITE` / `RDMA_READ` operations in bandwidth sub-benchmarks.
- Byte-size flags (`--max-mr-bytes`, `--mr-bytes`, `--bytes`, `--bw-total-bytes`, `--lat-sizes`, `--bw-sizes`) accept `K`/`M`/`G` binary suffixes (`64K`, `4M`, `2G`).
- Idle `Service` and `ThreadedLink` workers sleep in `ppoll` after `--spin-us` elapses without polling CPU timers, and blocking CQ waits use paired `eventfd` notifications (`client_wake_fd`).

## Fault reporting and coordinated stops

- On link error, heartbeat timeout, or closed stream, `usb4-rdma-ctl serve` logs local node/epoch/port/link ID and exits nonzero cleanly.
- Paired test harnesses can pass `--shutdown-fd <fd>` (`--shutdown-timeout-ms`, default `5,000 ms`) to coordinate clean `PREPARE`/`PREPARED`/`RELEASE` teardown across both daemons before signaling `SIGTERM`/`SIGINT`.
