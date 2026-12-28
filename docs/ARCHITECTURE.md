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

Separate bounded queues and per-virtual-channel credits (`0..=7`, up to 7 transit VCs) let direct and control traffic advance when bulk or transit traffic stalls. The router supports up to 256 nodes and 4096 links across directional asymmetric speeds (`10G`–`120G:40G`) and mixed transports under `ecmp`, `wcmp`, and `max-bandwidth` policies with SWRR weighted multi-rail/multi-path striping, fast-tier control pinning, and LASH acyclic virtual channels, forwards transit frames cut-through into egress TX rings when ready, reassembles multi-rail frames by offset, and reports success after remote commit. Repeated `--peer <id>=<spec>` flags converge multi-node topologies automatically via `U4LS`/`U4LC`/`U4LA` link-state discovery before starting the fabric. Cable failure ends the epoch and retires outstanding work.

For one-sided SDK memory, core maps a sealed `memfd` owned by the client. OFI can also register ordinary host memory. That path progresses through its OFI endpoint and core host-memory registry, which validates the key and copies before producing an acknowledgement. The core tagged endpoint owns mask matching, eager and rendezvous flow, and the host software RMA envelope over QPs. The OFI library maps libfabric calls and CQ entries to that endpoint.

See [wire protocol](PROTOCOL.md), [memory ownership](MEMORY.md), and [qualification](QUALIFICATION.md).
