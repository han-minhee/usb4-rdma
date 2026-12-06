# Changelog

## 0.1.0

### Highlights

- The USB4STREAM daemon and `usb4-rdma` Rust SDK support bonded links, tagged
  send and receive, one-sided reads and writes, and shared `memfd` registration. The Linux daemon
  supports `io_uring` and ConfigFS busy-poll backends. [Wire protocol](docs/PROTOCOL.md)
- The Open MPI provider exposes `FI_EP_RDM` for host messaging, collectives,
  and manual-progress RMA with libfabric 2.7.0 or later. [MPI guide](docs/MPI.md)
- The NCCL and RCCL Net v12 plugins use pinned host staging for GPU buffers.
  The release includes launchers for [vLLM](adapters/vllm/README.md) and
  [SGLang](adapters/sglang/README.md).
- The [llama.cpp adapter](adapters/llama-rpc/README.md) includes the `ggml-rpc`
  shared library and [C header](include/usb4_rpc.h), with pipelined sends and
  double-buffered receives.
- `usb4-sim` provides in-memory and Unix-socket transports for software testing.

[Installation and runtime requirements](docs/RELEASE.md#install-the-linux-bundle) ·
[Crate list](crates/README.md) · [Two-host setup](docs/QUICKSTART.md)
