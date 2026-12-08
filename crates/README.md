# USB4 RDMA for Rust

Use `usb4-rdma` for tagged messaging, registered host memory, and one-sided reads and writes over direct USB4. Install `usb4-rdma-ctl` to run the per-host daemon (Rust 1.100+).

Build from the [tagged source quickstart](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md#1-install). After crates.io publication, install from the registry:

```sh
cargo add usb4-rdma
cargo install usb4-rdma-ctl --version 0.1.0 --locked
```

Try the [three-terminal quickstart](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md#local-emulation) on one Linux machine. The [SDK example](https://github.com/han-minhee/usb4-rdma/blob/main/crates/usb4-rdma/examples/round_trip.rs) writes to a peer and reads the bytes back using two emulated daemons.

For physical USB4, provision the link (`sudo "$(command -v usb4-rdma-ctl)" init --apply`), start the daemon (`usb4-rdmad` on node 0, `usb4-rdmad -n 1` on node 1), and connect from Rust with `usb4_rdma::Context::open_default()`. No config file or `USB4_RDMA_SOCKET` override is required for two-host setups (`open_default()` checks `USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, then `/tmp/usb4-rdma-<uid>/node.sock`).

See the [quickstart](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md), [SDK source](https://github.com/han-minhee/usb4-rdma/blob/main/crates/usb4-rdma/src/lib.rs), and [emulation examples](https://github.com/han-minhee/usb4-rdma/tree/main/crates/usb4-rdma-core/examples).

| Crate | Role |
| --- | --- |
| `usb4-rdma` | Public Rust SDK |
| `usb4-rdma-core` | Daemon IPC client, fabric runtime, and low-level interfaces |
| `usb4-rdma-ctl` | Daemon (`usb4-rdmad`), endpoint management (`usb4-rdma-ctl`), and benchmarks |
| `usb4-proto` | Portable wire codec and stream framing |
| `usb4-stream-hal` | USB4STREAM, bonded links, and optional Linux `uring` |
| `usb4-sim` | In-memory and Unix-socket transports for tests |
| `usb4-gpu-staging` | Host staging for accelerator transfers |
| `usb4-ofi-provider` | OFI plugin (`native`, libfabric 2.7.0 or later) |
| `usb4-nccl-net` | NCCL/RCCL net v12 plugin (`rocm` and `cuda` features) |
| `usb4-llama-rpc` | ggml-rpc C library and bundled `include/usb4_rpc.h` |

[Build the native plugins and Linux bundle](https://github.com/han-minhee/usb4-rdma/blob/main/docs/RELEASE.md)
