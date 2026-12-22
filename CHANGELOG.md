# Changelog

## [0.1.3] - Unreleased

### Highlights

- **Zero-copy & pipelined data path**: Added zero-copy MR TX, express control rings, `io_uring` wakeups, FIFO pipelined sends in `usb4-rdma-core`, and pipelined RPC/NCCL rings with tuned `uring` defaults.
- **Cross-platform packaging hygiene**: Replaced all 11 Git symlinks (`crates/*/LICENSE` and `crates/usb4-llama-rpc/include/usb4_rpc.h`) with byte-verified regular copies so Windows checkouts and `.crate` archives package full license and header files.
- **API & codebase cleanup**: Removed the legacy `report_transfer_completion` duplex protocol shim, deprecated `--backend` CLI aliases (`thunderbolt-rdma`, `tcp`), and `tcp://` endpoint URI alias; removed 74 blanket glob-import shims and unused `thiserror` dependency in `usb4-stream-hal`; shared `usb4-rdma-ctl` helpers via library module and split daemon orchestration.

## [0.1.2] - 2026-12-18

### Highlights

- **macOS host & SDK portability**: Ported `usb4-proto`, `usb4-stream-hal`, `usb4-sim`, `usb4-rdma-core`, `usb4-rdma`, `usb4-rdma-ctl`, `usb4-llama-rpc`, and `usb4-gpu-staging` to macOS arm64 using cross-platform wake channels, unlinked temp shared memory, `getpeereid` credentials, and microsecond `select`/`poll` fallbacks behind the v2 IPC contract.
- **USB4-IP transport & discovery**: Added `usb4_ip` (`thunderbolt-net` and macOS `Thunderbolt Bridge` / `Thunderbolt N` discovery with carrier-aware `up` checks, `TCP_NODELAY`, scoped IPv6 `%ifname` resolution, `U4DP` UDP peer beacons, and `POLLOUT` TX wakeup in `Service`).
- **macOS Thunderbolt RDMA / `libibverbs` backend**: Added dynamic `librdma.dylib` / `libibverbs.so.1` loading (`IBV_TRANSPORT_THUNDERBOLT = 100`, 2-MR TX/RX slab pools, and `RESET -> INIT -> RTR -> RTS` QP setup) with SDK ABI layout tests against macOS `infiniband/verbs.h`.
- **Automatic best-path selection (`--backend auto`)**: Made `--backend auto` the daemon default (`USB4STREAM` on Linux ConfigFS hosts with tuned defaults preserved, `Thunderbolt RDMA` between enabled peers, and `USB4-IP` cross-OS/fallback via `U4NK` handshake), extended `usb4-rdma-ctl doctor` with `os`, `recommended_backend`, `usb4_ip_interfaces`, and `thunderbolt_rdma` status, and consolidated workspace fabric/bench helpers and documentation styling.

### Compatibility & Qualification Notes

- Marked `usb4_stream_hal::TransportKind` as `#[non_exhaustive]` to match `0.1.1` public enum hardening.
- Wire protocol and daemon IPC versions remain `v2`, and `--backend auto` is now the default for `usb4-rdmad` (`--backend rdma` rejects unsupported peers without silent downgrade).
- Cross-OS `USB4-IP` (`gpu02 ↔ mac01`, `mac01 ↔ gpu01`) and Linux GPU-to-GPU (`gpu02 ↔ gpu01`) `auto` negotiation and `verify`/`bench` suites passed live; macOS `IBV_TRANSPORT_THUNDERBOLT` (`rdma_ctl enable`) and physical Linux ↔ macOS cable `USB4-IP` qualification remain experimental pending hardware attachment ([roadmap](docs/ROADMAP.md)).

## [0.1.1] - 2026-12-11

### Highlights

- **Multi-hop routing & link chaining**: Added bandwidth-aware shortest-path routing with 4-path ECMP striping, LASH acyclic virtual channels (`1..=4` plus Up*/Down* escape), cut-through forwarding, `Cluster::chain`/`ring`/`mesh` builders, and `usb4-rdma-ctl topology generate|inspect`. [Wire protocol](docs/PROTOCOL.md)
- **Transport & power tuning**: Added adaptive compact wire headers (`U4C`/`U4W`/`U4I`), 64 KiB chunks, 32 KiB inline eager `SEND`, `--checksum header` default (header CRC32 with RS-FEC/HEC/LCRC payload integrity), `/dev/cpu_dma_latency=0` locking under `usb4-busy-poll`, ConfigFS `init --reset`/`teardown`/`couple`, and `usb4-rdma-ctl doctor` host-tuning, TUN, and `RLIMIT_MEMLOCK` checks.
- **`dma-buf` & GPU staging**: Added `ProtectionDomain::reg_mr_dmabuf` with `DMA_BUF_IOCTL_SYNC` coherency, wired NCCL/RCCL Net v12 `regMrDmaBuf` with a bounded lazy-unpinning `RegistrationCache`, and added `usb4-gpu-staging` sysfs UMA inspection. [Memory ownership](docs/MEMORY.md)
- **Out-of-band TUN bootstrap & telemetry**: Added `--oob-iface` (`Kind::OobPacket`) with automatic `/24` IPv4/MTU/UP configuration (`--oob-no-configure` opt-out), `--oob-iface` support in the [vLLM](adapters/vllm/README.md) and [SGLang](adapters/sglang/README.md) launchers, and expanded `FabricStats` / `usb4-rdma-ctl monitor` telemetry.

### Breaking API & Upgrade Notes

- Added `#[non_exhaustive]` to `usb4_proto::Error`, `usb4_proto::protocol::Kind`, `WcOpcode`, `WcStatus`, `DeviceAttr`, `FabricStats`, `ChecksumMode`, and `ControlEvent`, and added fields to `DeviceAttr` (`max_eager_bytes`, `supports_dmabuf`) and `FabricStats` (checksum, OOB, and routing counters).
- Wire protocol and daemon IPC version numbers remain v2, but `0.1.1` daemons and clients must be upgraded together due to compact headers, 64 KiB chunks, `--checksum header` defaults, and `dma-buf` registration.

## [0.1.0] - 2026-12-08

### Highlights

- **Daemon, CLI & Rust SDK**: `usb4-rdmad`, `usb4-rdma-ctl`, and `usb4-rdma` support multi-link bonding, tagged `SEND`/`RECV`, one-sided `RDMA_WRITE`/`RDMA_READ`, and shared `memfd` registration over `io_uring` and ConfigFS busy-poll backends, with zero-config two-host defaults (`usb4-rdma-ctl init --apply`, `usb4-rdmad`, `Context::open_default()`). [Wire protocol](docs/PROTOCOL.md)
- **Open MPI provider**: `FI_EP_RDM` provider for host messaging, collectives, and manual-progress RMA with libfabric 2.7.0+. [MPI guide](docs/MPI.md)
- **NCCL / RCCL plugin**: Net v12 plugin with pinned host staging for GPU buffers and launchers for [vLLM](adapters/vllm/README.md) and [SGLang](adapters/sglang/README.md).
- **llama.cpp adapter**: `libusb4_rpc.so` (`include/usb4_rpc.h`) with pipelined sends and double-buffered receives. [Adapter guide](adapters/llama-rpc/README.md)
- **Software emulation**: `usb4-sim` and `--emulated-dir` provide in-memory and Unix-socket transports for hardware-free testing.

[Quickstart](docs/QUICKSTART.md) · [Crate list](crates/README.md) · [Release](docs/RELEASE.md)
