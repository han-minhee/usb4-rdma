---
hide:
  - toc
---

# RDMA over USB4

Connect two hosts with USB4 or Thunderbolt cables. The Rust SDK supports tagged messages, registered memory, and one-sided reads and writes.

## Install v0.1.2

Add the SDK from your Rust project.

```sh
cargo add usb4-rdma
```

Install the CLI and daemon with Rust 1.100 or later and a C toolchain.

```sh
cargo install usb4-rdma-ctl --version 0.1.2 --locked
```

[SDK on crates.io](https://crates.io/crates/usb4-rdma/0.1.2)
[SDK API on docs.rs](https://docs.rs/usb4-rdma/0.1.2/usb4_rdma/)
[CLI on crates.io](https://crates.io/crates/usb4-rdma-ctl/0.1.2)
[Linux bundle](docs/RELEASE.md#install-the-linux-bundle)
{ .link-row }

[Try the local quickstart](docs/QUICKSTART.md#local-emulation){ .md-button .md-button--primary }

![Applications use local IPC to reach each daemon. The daemons communicate over one or more USB4 cables.](docs/usb4-rdma-topology.svg){ .architecture }

## Choose an interface

| Application | Integration |
| --- | --- |
| Rust client | [Run a one-sided write and read-back](sdk/round-trip.md) |
| MPI application | [Load the libfabric provider](docs/MPI.md) |
| GPU inference | [vLLM](adapters/vllm/README.md), [SGLang](adapters/sglang/README.md), or [llama.cpp RPC](adapters/llama-rpc/README.md) |

## Measured performance

<!-- measured performance -->
