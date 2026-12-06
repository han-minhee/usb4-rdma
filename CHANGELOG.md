# Changelog

All notable changes to `usb4-rdma` will be documented in this file.

## [0.1.0] - 2026-12-08

### Highlights

- **Bonded USB4STREAM fabric & daemon (`usb4-rdma-ctl`, `usb4-stream-hal`, `usb4-proto`, `usb4-rdma-core`)**:
  - Userspace RDMA wire protocol and daemon IPC v2 over Linux `USB4STREAM` (`/dev/tbstream*`), supporting two-sided tagged `SEND`/`RECV`, one-sided `RDMA_WRITE`/`RDMA_READ`/`RDMA_WRITE_WITH_IMM`, shared `memfd` MRs (`SCM_RIGHTS`), and bounded `1 MiB` local-MR IPC arena.
  - Multi-link striping with CCD-pinned direct-slot `ThreadedLink` TX coalescing (`writev` up to 16 slots), `8 × 526 KiB` slab-ring RX, optional Linux `io_uring` backend (`--backend uring` / `--sqpoll`), and `usb4-busy-poll` ConfigFS backend.
  - Low-overhead hot path with eventfd daemon/client wakeups (`wake_fd`/`client_wake_fd`), dense atomic MR table, 16-deep pipelined `RDMA_WRITE`s, and 8-window pipelined bulk rendezvous (`PIPE_WINDOWS = 8`).
- **OFI / Open MPI provider (`usb4-ofi-provider`)**: `libusb4-fi.so` `FI_EP_RDM` provider targeting libfabric `>= 2.7.0`, with pipelined `64 × 64 KiB` small + `4 × 4 MiB` bulk pre-registered rings.
- **NCCL / RCCL Net v12 plugin & GPU staging (`usb4-nccl-net`, `usb4-gpu-staging`)**:
  - `librccl-net-usb4.so` (ROCm) and `libnccl-net-usb4.so` (CUDA) with inline `FLAG_IPC_INLINE_READY` fast path for decode-size collectives and GPU-registered `2 × 16 MiB` `StagePool` bulk staging (`1 MiB < len <= 16 MiB`).
  - Turnkey environment scripts and launchers for distributed TP=2 serving under [`adapters/vllm/`](adapters/vllm/README.md) and [`adapters/sglang/`](adapters/sglang/README.md).
- **llama.cpp `ggml-rpc` transport (`usb4-llama-rpc`)**:
  - `libusb4_rpc.so` + [`include/usb4_rpc.h`](include/usb4_rpc.h) with 2-deep `8 MiB` send pipelining, overlapped request TX / reply RX draining, double-buffered `8 MiB` receive windows, and single-thread `Usb4Socket` transaction reuse under [`adapters/llama-rpc/`](adapters/llama-rpc/README.md).
- **Deterministic simulation (`usb4-sim`)**: In-memory and Unix-socket stream transports for offline protocol, framing, and `loom` concurrency verification.

### System Requirements

- **OS**: Linux x86-64 with kernel `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, and `CONFIG_CONFIGFS_FS`.
- **Rust toolchain** (building from source / crates.io): Rust `1.100.0+`, `edition = "2024"`, `cbindgen` (`usb4-llama-rpc`), `libfabric >= 2.7.0` dev headers (`usb4-ofi-provider --features native`).
- **Optional runtimes**: ROCm (`amdhip64`) or CUDA (`cudart`) for GPU collectives; `io_uring` support with `RLIMIT_MEMLOCK >= 8 MiB` for `--backend uring`.
