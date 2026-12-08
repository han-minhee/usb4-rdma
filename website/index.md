---
hide:
  - toc
---

# RDMA over USB4

Use direct USB4 or Thunderbolt cables to connect two hosts. A daemon on each host manages the links. Rust applications use the SDK for tagged messaging, registered memory, and one-sided reads and writes.

[Try the local quickstart](docs/QUICKSTART.md#local-emulation){ .md-button .md-button--primary }
[Explore the Rust SDK](crates/README.md){ .md-button }

![Each application connects to its local daemon over IPC. The two daemons exchange data over one or more USB4 cables.](docs/usb4-rdma-topology.svg){ .architecture }

## Choose an interface

| Application | Integration |
| --- | --- |
| Rust client | [Run a one-sided write and read-back](sdk/round-trip.md) |
| MPI application | [Load the libfabric provider](docs/MPI.md) |
| GPU inference | [vLLM](adapters/vllm/README.md), [SGLang](adapters/sglang/README.md), or [llama.cpp RPC](adapters/llama-rpc/README.md) |

## Measured performance

<!-- measured performance -->
