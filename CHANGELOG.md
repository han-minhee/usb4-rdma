# Changelog

## [0.1.0] - 2026-12-08

### Highlights

- **Daemon, CLI & Rust SDK**: `usb4-rdmad`, `usb4-rdma-ctl`, and `usb4-rdma` support multi-link bonding, tagged `SEND`/`RECV`, one-sided `RDMA_WRITE`/`RDMA_READ`, and shared `memfd` registration over `io_uring` and ConfigFS busy-poll backends, with zero-config two-host defaults (`usb4-rdma-ctl init --apply`, `usb4-rdmad`, `Context::open_default()`). [Wire protocol](docs/PROTOCOL.md)
- **Open MPI provider**: `FI_EP_RDM` provider for host messaging, collectives, and manual-progress RMA with libfabric 2.7.0+. [MPI guide](docs/MPI.md)
- **NCCL / RCCL plugin**: Net v12 plugin with pinned host staging for GPU buffers and launchers for [vLLM](adapters/vllm/README.md) and [SGLang](adapters/sglang/README.md).
- **llama.cpp adapter**: `libusb4_rpc.so` (`include/usb4_rpc.h`) with pipelined sends and double-buffered receives. [Adapter guide](adapters/llama-rpc/README.md)
- **Software emulation**: `usb4-sim` and `--emulated-dir` provide in-memory and Unix-socket transports for hardware-free testing.

[Quickstart](docs/QUICKSTART.md) · [Crate list](crates/README.md) · [Release](docs/RELEASE.md)
