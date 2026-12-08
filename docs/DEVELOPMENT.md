# Development

## Documentation site

Use Python 3.12 in a virtual environment. From the repository root run `python -m pip install -r website/requirements.txt` and `python website/build.py`. Preview with `python -m http.server --directory target/pages`. GitHub Pages deploys the site from `main`.

## Workspace checks

Use the Rust toolchain in `rust-toolchain.toml`, a C11 compiler, Python 3, `pkg-config`, and libfabric 2.7.0+ headers for the OFI provider. `scripts/test-plugins.sh` also uses `cbindgen` 0.29.2 to verify `include/usb4_rpc.h`.

Workspace tests require `io_uring` with registered buffers and run without USB4 hardware or GPU SDKs. Locate symbols with `rg` in the owning crate and use focused checks during iteration:

```sh
cargo check --locked -p usb4-rdma-core --message-format=short
cargo test --locked -p usb4-rdma-core --quiet
sh scripts/check.sh
```

`sh scripts/check.sh` runs formatting, clippy, workspace tests, plugin checks, and IPC examples. For the 4-rank OFI emulation check, install the [reference MPI stack](MPI.md#build-from-source) and run `make -C adapters/ofi && sh adapters/ofi/test.sh`. See [adapters/llama-rpc/README.md](../adapters/llama-rpc/README.md) for the `ggml-rpc` fixture.

## Daemon (`usb4-rdmad`) and transport backends

| Profile | Mechanism | Notes |
| --- | --- | --- |
| `uring` | Linux `io_uring` (`busy_poll=0`, `throttling=0`) | Default on Linux; `--sqpoll` opt-in |
| `usb4` | Readiness polling (`busy_poll=0`) | Keeps endpoint moderation; `200 µs` spin, `100 µs` probe |
| `usb4-busy-poll` | Kernel busy polling (`busy_poll=1`) | Per-link workers; `500 µs` spin, `50 µs` probe |
| `emulated` / `emulated-uring` | Unix socket reactor | Software testing (`--emulated-dir` implies `emulated`) |

Native operation requires `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, and `CONFIG_CONFIGFS_FS` (`usb4-rdma-ctl doctor`).

- **Optional config & defaults**: `usb4-rdma-ctl init` auto-detects `--service` when one supported stream service exists; `usb4-rdmad` defaults to node `0`, `--epoch 1`, and auto-discovers ConfigFS endpoints when `-c/--config` is omitted; `usb4-rdmad`, `monitor`, `bench`, and `Context::open_default()` resolve the IPC socket via `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`.
- **Affinity & idle behavior**: `usb4-rdmad --pin-cores <bool>` pins `Service` and per-link workers to primary L3/CCD physical cores (default `true` for `usb4` / `usb4-busy-poll`). Idle workers sleep in `ppoll` after `--spin-us` elapses; blocking CQ waits use `eventfd` (`client_wake_fd`).
- **Size flags**: `--max-mr-bytes`, `--mr-bytes`, `--bytes`, `--bw-total-bytes`, `--lat-sizes`, and `--bw-sizes` accept `K`/`M`/`G` binary suffixes (`64K`, `4M`, `2G`).
- **Faults & coordinated stops**: On link error or timeout, `usb4-rdmad` logs node/epoch/port/link ID and exits nonzero. Internal test harnesses can pass `--shutdown-fd <fd>` (`--shutdown-timeout-ms`, default `5000`) for coordinated `PREPARE`/`PREPARED`/`RELEASE` teardown.
