# usb4-rdma

[![Latest tag](https://img.shields.io/github/v/tag/han-minhee/usb4-rdma)](https://github.com/han-minhee/usb4-rdma/tags)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

Userspace RDMA over direct USB4/Thunderbolt cables. A daemon on each
host owns the USB4STREAM endpoints and stripes traffic across available cables.

![Two hosts run usb4-rdma-ctl. Each Rust SDK client or adapter uses local IPC, and the daemons exchange data over USB4STREAM.](docs/usb4-rdma-topology.svg)

## Quickstart

1. On both hosts, run `cargo build --locked --release -p usb4-rdma-ctl` from this checkout and add the absolute path to `target/release` to your PATH.
2. Connect the cables. On host A, run `sudo "$(command -v usb4-rdma-ctl)" init --apply`. Run the same command on host B with the printed `--in-hopid` and `--out-hopid` values.
3. Run `usb4-rdma-ctl serve` on host A and `usb4-rdma-ctl serve -n 1` on host B. Verify with `usb4-rdma-ctl monitor --links`.

See the [quickstart guide](docs/QUICKSTART.md) for kernel requirements, multi-cable setup, and local emulation.

## Interfaces

| Interface | Use |
| --- | --- |
| [Rust SDK](crates/README.md) | Tagged messaging, registered memory, and one-sided reads and writes |
| [Libfabric / Open MPI](docs/MPI.md) | Host messaging and RMA through the `usb4` provider |
| [NCCL / RCCL](docs/ROCM.md) | GPU collectives with launchers for vLLM and SGLang |
| [llama.cpp](adapters/llama-rpc/README.md) | Distributed inference through the ggml-rpc adapter |

## Performance

Measured on two Ryzen AI Max+ 395 hosts at commit `d4d7249`. The USB4 setup
used two 40 Gbit/s cables with two streams per cable. Results are medians
across three trials.

| Workload | 10 GbE TCP | Dual USB4 |
| --- | ---: | ---: |
| 16 MiB combined full-duplex goodput | 16.31 Gbit/s | **76.46 Gbit/s** |
| 16 MiB one-way goodput (write / read) | 9.37 Gbit/s | **38.44 / 40.65 Gbit/s** |
| 64 B ping-pong half-RTT (p50) | 34.90 µs | **6.69 µs** |
| 1 MiB host `f32` SUM AllReduce (p50) | 1,270.5 µs | **299.1 µs** |

[Benchmark methodology and results](benchmarks/README.md)

[Architecture](docs/ARCHITECTURE.md) · [Release](docs/RELEASE.md) · [Development](docs/DEVELOPMENT.md)
