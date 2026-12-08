# usb4-rdma

[![Latest tag](https://img.shields.io/github/v/tag/han-minhee/usb4-rdma)](https://github.com/han-minhee/usb4-rdma/tags)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Userspace RDMA over direct USB4/Thunderbolt cables. A daemon on each
host owns the USB4STREAM endpoints and stripes traffic across available cables.

![Two hosts run usb4-rdmad. Each Rust SDK client or adapter uses local IPC, and the daemons exchange data over USB4STREAM.](docs/usb4-rdma-topology.svg)

[Project documentation](https://han-minhee.github.io/usb4-rdma/) · [Try the SDK without hardware](docs/QUICKSTART.md#local-emulation)

## Quickstart

1. Build the daemon and CLI on both hosts from the tagged source using the [quickstart](docs/QUICKSTART.md#1-install). The Cargo installation and [Linux release bundle](docs/RELEASE.md) become available at publication.
2. Connect the cables. On host A, run `sudo "$(command -v usb4-rdma-ctl)" init --apply`. Run the same command on host B with the printed `--in-hopid` and `--out-hopid` values.
3. Run `usb4-rdmad` on host A and `usb4-rdmad -n 1` on host B. Verify with `usb4-rdma-ctl monitor --links`.

See the [quickstart guide](docs/QUICKSTART.md) for kernel requirements, multi-cable setup, and local emulation.

## Interfaces

| Interface | Use |
| --- | --- |
| [Rust SDK](crates/README.md) | `cargo add usb4-rdma` for tagged messaging, registered memory, and one-sided reads/writes |
| [Libfabric / Open MPI](docs/MPI.md) | Host messaging and RMA through the `usb4` provider |
| [NCCL / RCCL](docs/ROCM.md) | GPU collectives with launchers for vLLM and SGLang |
| [llama.cpp](adapters/llama-rpc/README.md) | Distributed inference through the ggml-rpc adapter |

## Performance

The 10 GbE and dual-cable results are medians across three trials on two Ryzen AI Max+ 395 hosts at commit `d4d7249`. The single-cable column shows the best reported goodput and the reported p50 latencies from a separate optimization run. Both USB4 setups used two streams per 40 Gbit/s cable. [Single-cable measurements](docs/PERFORMANCE_GOALS.md)

| Workload | 10 GbE TCP | Single USB4 | Dual USB4 |
| --- | ---: | ---: | ---: |
| 16 MiB combined full-duplex goodput | 16.31 Gbit/s | 42.00 Gbit/s | 76.46 Gbit/s |
| 16 MiB one-way goodput (write / read) | 9.37 Gbit/s | 20.94 / 21.96 Gbit/s | 38.44 / 40.65 Gbit/s |
| 64 B ping-pong half-RTT (p50) | 34.90 µs | 6.0–6.7 µs | 6.69 µs |
| 1 MiB host `f32` SUM AllReduce (p50) | 1,270.5 µs | 460.3 µs | 299.1 µs |

A separate one-cable run on November 25, 2026 used two streams on one 40 Gbit/s USB4 cable. For a 64 MiB payload, median goodput across five trials was **15.12 Gbit/s from A to B** and **14.47 Gbit/s from B to A**. [Per-direction measurements](benchmarks/results/link-profile-20261125.json)

[Benchmark methodology and results](benchmarks/README.md)

[Architecture](docs/ARCHITECTURE.md) · [Release](docs/RELEASE.md) · [Development](docs/DEVELOPMENT.md)
