# usb4-rdma

`usb4-rdma` turns direct Linux USB4/Thunderbolt cables (`USB4STREAM`) into a userspace RDMA fabric with one daemon per host (`usb4-rdma-ctl`), multi-cable striping, and drop-in adapters for Rust, Open MPI, NCCL/RCCL, and `llama.cpp`.

[Quickstart](docs/QUICKSTART.md) · [Rust SDK](crates/README.md) · [Benchmarks](benchmarks/README.md) · [Release](docs/RELEASE.md)

## Quickstart

Install the daemon on two hosts (`Rust 1.100+`):

```sh
cargo install usb4-rdma-ctl --version 0.1.0 --locked
```

Provision the link (auto-detects the local USB4STREAM service and prints the peer command):

```sh
# Host A (node 0)
sudo usb4-rdma-ctl init --apply

# Host B (node 1) — pass the swapped hop IDs printed on Host A
sudo usb4-rdma-ctl init --in-hopid <A_OUT> --out-hopid <A_IN> --apply
```

Start the daemon on each host (no config file or socket path required for two hosts):

```sh
# Host A
usb4-rdma-ctl serve

# Host B
usb4-rdma-ctl serve -n 1
```

Verify readiness on either host with `usb4-rdma-ctl monitor --links`. For custom multi-node topologies or local software testing (`--emulated-dir`), see the [quickstart guide](docs/QUICKSTART.md).

## Rust SDK

```sh
cargo add usb4-rdma
```

Connect to the running local daemon with `usb4_rdma::Context::open_default()` (reads `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`). See the [crate guide](crates/README.md) and [API docs](https://docs.rs/usb4-rdma).

## Interfaces

| Interface | Capabilities |
| --- | --- |
| **Daemon & CLI (`usb4-rdma-ctl`)** | Topology check (`doctor`), ConfigFS setup (`init`), multi-link daemon (`serve`), telemetry (`monitor`), and benchmarks (`bench`). |
| **Rust SDK (`usb4-rdma`)** | Protection domains, `memfd` & local memory registration, tagged `SEND`/`RECV`, and one-sided `RDMA_WRITE` / `RDMA_READ`. |
| **Libfabric & Open MPI** | `FI_EP_RDM` provider (`usb4`) for host messages, tags, and manual-progress RMA ([MPI guide](docs/MPI.md)). |
| **NCCL / RCCL plugin** | Net v12 library (`librccl-net-usb4.so` / `libnccl-net-usb4.so`) and launchers for [vLLM](adapters/vllm/README.md) and [SGLang](adapters/sglang/README.md) ([ROCm guide](docs/ROCM.md)). |
| **ggml-rpc adapter** | C byte stream (`libusb4_rpc.so`) and launcher for distributed `llama.cpp` ([adapter guide](adapters/llama-rpc/README.md)). |

## Host performance

Measured at commit `d4d7249` between two Ryzen AI Max+ 395 / Radeon 8060S hosts over two 40 Gbit/s USB4 cables vs. 10 GbE:

| Workload | 10 GbE TCP | Dual USB4 (4 streams) |
| --- | ---: | ---: |
| 16 MiB full duplex, combined | 16.31 Gbit/s | **76.46 Gbit/s** |
| 16 MiB one-way goodput (write / read) | 9.37 Gbit/s | **38.44 / 40.65 Gbit/s** |
| 64 B ping-pong half-RTT p50 | 34.9 µs | **6.7 µs** |
| 1 MiB host `f32` SUM AllReduce p50 | 1,270 µs | **299.1 µs** |

Dual-GPU `llama.cpp` serving (Qwen3.8 Flash Next IQ4_NL, Q8_0 KV) improved `30,720`-token prefill by 5.0% (`580.00` vs. `552.48` tok/s), decode to `17.75` tok/s, and `1,024`-token batched (`c=8`) TTFT by 21.1% (`9.889` vs. `12.537` s) over 10 GbE. See [benchmarks](benchmarks/README.md).

## Docs

[Architecture](docs/ARCHITECTURE.md) · [Wire protocol](docs/PROTOCOL.md) · [Memory ownership](docs/MEMORY.md) · [Qualification](docs/QUALIFICATION.md) · [Development](docs/DEVELOPMENT.md) · [Roadmap](docs/ROADMAP.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)
