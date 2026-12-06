# usb4-rdma

`usb4-rdma` turns direct Linux USB4/Thunderbolt cables (`USB4STREAM`) into a userspace RDMA fabric with one daemon per host (`usb4-rdma-ctl`), bonded multi-cable striping, and drop-in adapters for Rust, Open MPI, NCCL/RCCL, and `llama.cpp`.

[Install and connect two hosts](docs/QUICKSTART.md) · [Rust SDK](crates/README.md) · [Benchmarks](benchmarks/README.md) · [Release](docs/RELEASE.md)

## What it provides

| Interface | Capabilities |
| --- | --- |
| **Daemon & CLI (`usb4-rdma-ctl`)** | Peer discovery (`doctor`), ConfigFS endpoint provisioning (`init`), bonded multi-link daemon (`serve`), and live link telemetry (`monitor --links`). |
| **Rust SDK (`usb4-rdma`)** | Protection domains, shared `memfd` & local memory registration, two-sided tagged `SEND`/`RECV`, and one-sided `RDMA_WRITE` / `RDMA_READ`. |
| **Libfabric & Open MPI** | `FI_EP_RDM` provider (`usb4`) for host messages, tags, and manual-progress RMA ([MPI guide](docs/MPI.md)). |
| **NCCL / RCCL plugin** | Net v12 shared library (`librccl-net-usb4.so` / `libnccl-net-usb4.so`) plus turnkey vLLM & SGLang launchers for multi-node collectives ([ROCm guide](docs/ROCM.md), [vLLM adapter](adapters/vllm/README.md), [SGLang adapter](adapters/sglang/README.md)). |
| **ggml-rpc adapter** | Transactional C byte stream (`libusb4_rpc.so`) and tuned launcher for distributed `llama.cpp` ([adapter guide](adapters/llama-rpc/README.md)). |

[Roadmap](docs/ROADMAP.md)

## Rust SDK

```sh
cargo add usb4-rdma
```

Start a local daemon and point `USB4_RDMA_SOCKET` at its Unix socket.
Connect with `usb4_rdma::Context::open_default()`. See the [crate guide](crates/README.md)
and [SDK API docs](https://docs.rs/usb4-rdma).

## Host performance

Measured at usb4-rdma commit `d4d7249` between two Ryzen AI Max+ 395 / Radeon 8060S hosts with two 40 Gbit/s USB4 cables and 10 GbE.

| Workload | 10 GbE TCP | Dual USB4 (4 streams) |
| --- | ---: | ---: |
| 16 MiB full duplex, both directions combined | 16.31 Gbit/s | **76.46 Gbit/s** |
| 16 MiB one-way goodput (USB4 write / read) | 9.37 Gbit/s | **38.44 / 40.65 Gbit/s** |
| 64 B ping-pong half-RTT p50 | 34.9 µs | **6.7 µs** |
| 1 MiB host `f32` SUM AllReduce p50 | 1,270 µs | **299.1 µs** |

[Host benchmark results](benchmarks/README.md#current-benchmarks) · [v0.1 results and plots](benchmarks/README.md#v01-baselines)

## Dual-GPU llama.cpp serving

Qwen3.8 Flash Next (mixed IQ4_NL) on two Radeon 8060S GPUs with concurrency one, a 32,768-token context, and Q8_0 for both K and V. Each request generated 64 tokens. Rates are medians.

| Prompt tokens | RPC transport | Prefill (tok/s) | Decode (tok/s) |
| ---: | --- | ---: | ---: |
| 512 | Stock llama.cpp RPC over 10 GbE | 443.28 | 18.83 |
| 512 | USB4 RDMA over two cables | 466.57 | 21.10 |
| 30,720 | Stock llama.cpp RPC over 10 GbE | 484.20 | 15.86 |
| 30,720 | USB4 RDMA over two cables | 509.67 | 17.74 |

USB4 RDMA improved long-prompt prefill by 5% and decode by 12% over stock RPC. [Serving methodology and results](benchmarks/README.md#dual-gpu-llamacpp-serving)

## Docs

[Architecture](docs/ARCHITECTURE.md) · [Wire protocol](docs/PROTOCOL.md) · [Memory ownership](docs/MEMORY.md) · [Qualification](docs/QUALIFICATION.md) · [Development](docs/DEVELOPMENT.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)
