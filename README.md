# usb4-rdma

`usb4-rdma` turns direct Linux USB4/Thunderbolt cables (`USB4STREAM`) into a userspace RDMA fabric with one daemon per host (`usb4-rdma-ctl`), bonded multi-cable striping, and drop-in adapters for Rust, Open MPI, NCCL/RCCL, and `llama.cpp`.

[Connect two hosts](docs/QUICKSTART.md) · [Benchmarks](benchmarks/README.md) · [Benchmark commands](docs/BENCHMARK.md) · [Release](docs/RELEASE.md)

## What it provides

| Interface | Capabilities |
| --- | --- |
| **Daemon & CLI (`usb4-rdma-ctl`)** | Peer discovery (`doctor`), ConfigFS endpoint provisioning (`init`), bonded multi-link daemon (`serve`), and live link telemetry (`monitor --links`). |
| **Rust SDK (`usb4-rdma-core`)** | Protection domains, shared `memfd` & local memory registration, two-sided tagged `SEND`/`RECV`, and one-sided `RDMA_WRITE` / `RDMA_READ`. |
| **Libfabric & Open MPI** | `FI_EP_RDM` provider (`usb4`) for host messages, tags, and manual-progress RMA ([MPI guide](docs/MPI.md)). |
| **NCCL / RCCL plugin** | Net v12 shared library (`librccl-net-usb4.so` / `libnccl-net-usb4.so`) for multi-node PyTorch & SGLang/vLLM collectives ([ROCm guide](docs/ROCM.md)). |
| **ggml-rpc adapter** | Transactional C byte stream (`libusb4_rpc.so`) for distributed `llama.cpp` ([adapter guide](adapters/llama-rpc/README.md)). |

[Rust crate guide](crates/README.md) · [Roadmap](docs/ROADMAP.md)

## Host performance

Measured at usb4-rdma commit `9c71d8b` between two Ryzen AI Max+ 395 / Radeon 8060S hosts with two 40 Gbit/s USB4 cables and 10 GbE.

| Workload | 10 GbE TCP | Dual USB4 (4 streams) |
| --- | ---: | ---: |
| 16 MiB full duplex, both directions combined | 16.31 Gbit/s | **76.46 Gbit/s** |
| 16 MiB one-way goodput (USB4 write / read) | 9.37 Gbit/s | **38.44 / 40.65 Gbit/s** |
| 64 B ping-pong half-RTT p50 | 34.9 µs | **6.7 µs** |
| 1 MiB host `f32` SUM AllReduce p50 | 1,270 µs | **299.1 µs** |

[Host benchmark results](benchmarks/README.md#current-benchmarks) · [v0.1 results and plots](benchmarks/README.md#v01-baselines)

## Dual-GPU llama.cpp serving

Qwen3.8 Flash Next with a mixed IQ4_NL GGUF on two Radeon 8060S GPUs. Each request used a 1,024-token prompt and generated 64 tokens at concurrency four.

| RPC transport | Time to first token p50 | Aggregate throughput |
| --- | ---: | ---: |
| Stock llama.cpp RPC over 10 GbE | 5.64 s | 19.99 tok/s |
| USB4 RDMA over two cables | 6.30 s | 21.16 tok/s |

[Serving results for all workloads](benchmarks/README.md#dual-gpu-llamacpp-serving)

## Docs

[Architecture](docs/ARCHITECTURE.md) · [Wire protocol](docs/PROTOCOL.md) · [Memory ownership](docs/MEMORY.md) · [Qualification](docs/QUALIFICATION.md) · [Development](docs/DEVELOPMENT.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)
