# Architecture

[Quickstart](QUICKSTART.md) · [Wire protocol](PROTOCOL.md) · [Memory ownership](MEMORY.md) · [Qualification](QUALIFICATION.md)

Each host runs one `usb4-rdmad` process that owns the USB4STREAM endpoints. Applications use the Rust SDK or a framework adapter. The shared reactor assigns queue pairs, memory keys, credits, and rails.

| Crate | Responsibility |
| --- | --- |
| `usb4-rdma` | Public Rust SDK for messaging and one-sided operations |
| `usb4-proto` | Portable little-endian wire frames, borrowed header validation, CRC32, reassembly, and pooled packet storage |
| `usb4-stream-hal` | `StreamTransport`, `USB4STREAM` ConfigFS/`io_uring`, macOS Thunderbolt RDMA (`librdma`), `USB4-IP` (`thunderbolt-net` / Thunderbolt Bridge), and `auto://` negotiation |
| `usb4-rdma-core` | Fabric routing, per-hop flow control, QP/CQ progress, memory protection, and same-user Unix IPC |
| `usb4-sim` | Deterministic in-memory stream faults and Unix-socket emulation |
| `usb4-gpu-staging` | Pinned CUDA, ROCm, and Level Zero copy buffers and a verified UMA mapping interface |
| `usb4-nccl-net` | Separate vendor builds of the NCCL and RCCL net v12 plugin |
| `usb4-ofi-provider` | Libfabric RDM tagged messaging and manual-progress host RMA |
| `usb4-llama-rpc` | Transactional byte stream and C ABI for ggml-rpc |
| `usb4-rdma-ctl` | Provisioning, diagnostics, daemon entry point, and benchmarks |

The HAL and simulator share a framer. Core uses the HAL transport interface. Each plugin builds as a separate shared library and keeps vendor types out of the reactor.

- **Fabric routing:** Separate per-VC bounded queues (`0..=7`) isolate control from bulk traffic. Supports up to 256 nodes / 4096 links with `ecmp`, `wcmp`, and `max-bandwidth` policies, SWRR multi-rail striping, cut-through forwarding, and LASH acyclic VCs.
- **Multi-node discovery:** Repeated `--peer <id>=<spec>` flags converge link-state topologies (`U4LS`/`U4LC`/`U4LA`) before fabric start; cable failure ends the epoch and retires in-flight work.
- **Memory & OFI:** One-sided SDK memory maps a client-owned sealed `memfd`. OFI also registers host memory via core's host-memory registry and maps libfabric calls onto core's tagged/RMA endpoint.

See [wire protocol](PROTOCOL.md), [memory ownership](MEMORY.md), and [qualification](QUALIFICATION.md).
