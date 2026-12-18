# USB4 RDMA for Rust

The `usb4-rdma` SDK supports tagged messages, registered host memory, and one-sided reads and writes over USB4. Each host runs a daemon from `usb4-rdma-ctl` (Rust 1.100+ to build).

Add the SDK from your Rust project and install the CLI and daemon on each host.

```sh
cargo add usb4-rdma
cargo install usb4-rdma-ctl --version 0.1.2 --locked
```

On one host, [start two emulated daemons](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md#local-emulation). The [SDK example](https://github.com/han-minhee/usb4-rdma/blob/main/crates/usb4-rdma/examples/round_trip.rs) writes to the peer and reads the bytes back.

For physical links, follow the [two-host setup](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md). Connect to the local daemon with `usb4_rdma::Context::open_default()`.

[SDK on crates.io](https://crates.io/crates/usb4-rdma/0.1.2) · [SDK API on docs.rs](https://docs.rs/usb4-rdma/0.1.2/usb4_rdma/) · [CLI on crates.io](https://crates.io/crates/usb4-rdma-ctl/0.1.2) · [Emulation examples](https://github.com/han-minhee/usb4-rdma/tree/main/crates/usb4-rdma-core/examples)

| Crate | Role |
| --- | --- |
| `usb4-rdma` | Public Rust SDK |
| `usb4-rdma-core` | Daemon IPC client, fabric runtime, and low-level interfaces |
| `usb4-rdma-ctl` | Daemon (`usb4-rdmad`), endpoint management (`usb4-rdma-ctl`), and benchmarks |
| `usb4-proto` | Portable wire codec and stream framing |
| `usb4-stream-hal` | USB4STREAM, Thunderbolt RDMA, USB4-IP, bonded links, and optional Linux `uring` |
| `usb4-sim` | In-memory and Unix-socket transports for tests |
| `usb4-gpu-staging` | Host staging, `dma-buf` sync, UMA inspection, and lazy registration cache |
| `usb4-ofi-provider` | OFI plugin (`native`, libfabric 2.7.0 or later) |
| `usb4-nccl-net` | NCCL/RCCL net v12 plugin (`rocm` and `cuda` features) |
| `usb4-llama-rpc` | ggml-rpc C library and bundled `include/usb4_rpc.h` |

[Build the native plugins and Linux bundle](https://github.com/han-minhee/usb4-rdma/blob/main/docs/RELEASE.md)
