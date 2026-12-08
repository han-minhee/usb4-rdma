# usb4-rdma

[![Latest tag](https://img.shields.io/github/v/tag/han-minhee/usb4-rdma)](https://github.com/han-minhee/usb4-rdma/tags)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Userspace RDMA over direct USB4 or Thunderbolt cables. One daemon per host owns the endpoints and stripes traffic across cables.

![Clients and adapters use local IPC. The daemons communicate over USB4STREAM.](docs/usb4-rdma-topology.svg)

[Project documentation](https://han-minhee.github.io/usb4-rdma/) · [Try the SDK without hardware](docs/QUICKSTART.md#local-emulation)

## Quickstart

1. [Build the daemon and CLI](docs/QUICKSTART.md#1-install) on both hosts. Cargo packages and the [Linux bundle](docs/RELEASE.md) follow publication.
2. Connect the cables. Run `sudo "$(command -v usb4-rdma-ctl)" init --apply` on host A, then run its printed peer command on host B.
3. Start `usb4-rdmad` on host A and `usb4-rdmad -n 1` on host B. Check `usb4-rdma-ctl monitor --links`.

## Interfaces

| Interface | Use |
| --- | --- |
| [Rust SDK](crates/README.md) | `cargo add usb4-rdma` for tagged messaging, registered memory, and one-sided reads/writes |
| [Libfabric / Open MPI](docs/MPI.md) | Host messaging and RMA through the `usb4` provider |
| [NCCL / RCCL](docs/ROCM.md) | GPU collectives with launchers for vLLM and SGLang |
| [llama.cpp](adapters/llama-rpc/README.md) | Distributed inference through the ggml-rpc adapter |

## Performance

10 GbE and dual USB4 show three-trial medians on two Ryzen AI Max+ 395 hosts at `d4d7249`. Single USB4 shows peak goodput and p50 latency from a separate run. Each 40 Gbit/s cable carried two streams. [Single-cable measurements](docs/PERFORMANCE_GOALS.md)

| Workload | 10 GbE TCP | Single USB4 | Dual USB4 |
| --- | ---: | ---: | ---: |
| 16 MiB combined full-duplex goodput | 16.31 Gbit/s | 42.00 Gbit/s | 76.46 Gbit/s |
| 16 MiB one-way goodput (write / read) | 9.37 Gbit/s | 20.94 / 21.96 Gbit/s | 38.44 / 40.65 Gbit/s |
| 64 B ping-pong half-RTT (p50) | 34.90 µs | 6.0–6.7 µs | 6.69 µs |
| 1 MiB host `f32` SUM AllReduce (p50) | 1,270.5 µs | 460.3 µs | 299.1 µs |

On November 25, 2026, a separate single-cable test used two streams and a 64 MiB payload. Five-trial medians were **15.12 Gbit/s A to B** and **14.47 Gbit/s B to A**. [Per-direction measurements](benchmarks/results/link-profile-20261125.json)

[Benchmark methodology and results](benchmarks/README.md)

[Architecture](docs/ARCHITECTURE.md) · [Release](docs/RELEASE.md) · [Development](docs/DEVELOPMENT.md)
