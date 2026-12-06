# USB4 RDMA for Rust

Use `usb4-rdma` for tagged messaging, registered host memory, and
one-sided reads and writes over direct USB4. Install `usb4-rdma-ctl` to run
the daemon on each host. Both build with Rust 1.100 or later.

```sh
cargo add usb4-rdma
cargo install usb4-rdma-ctl --version 0.1.0 --locked
```

Provision USB4STREAM and start the daemon on each host. [Two-host setup](https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md)

Point `USB4_RDMA_SOCKET` at the daemon's Unix socket before calling
`usb4_rdma::Context::open_default()`. Use compatible SDK, daemon, and wire
protocol versions. The [SDK API docs](https://docs.rs/usb4-rdma) show how to
connect and register memory. The [emulation examples](https://github.com/han-minhee/usb4-rdma/tree/main/crates/usb4-rdma-core/examples)
demonstrate queue pairs, completions, and one-sided operations.

| Crate | Role |
| --- | --- |
| `usb4-rdma` | Public Rust SDK |
| `usb4-rdma-core` | Daemon IPC client, fabric runtime, and low-level interfaces |
| `usb4-rdma-ctl` | Daemon, endpoint management, and benchmarks |
| `usb4-proto` | Portable wire codec and stream framing |
| `usb4-stream-hal` | USB4STREAM, bonded links, and optional Linux `uring` |
| `usb4-sim` | In-memory and Unix-socket transports for tests |
| `usb4-gpu-staging` | Host staging for accelerator transfers |
| `usb4-ofi-provider` | OFI plugin (`native`, libfabric 2.7.0 or later) |
| `usb4-nccl-net` | NCCL/RCCL net v12 plugin (CUDA and ROCm features) |
| `usb4-llama-rpc` | ggml-rpc C library and bundled `include/usb4_rpc.h` |

[Build the native plugins and Linux bundle](https://github.com/han-minhee/usb4-rdma/blob/main/docs/RELEASE.md)
