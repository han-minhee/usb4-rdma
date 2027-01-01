<div align="center">

<img src="docs/usb4-rdma-icon.svg" alt="usb4-rdma" width="68" height="68">

# usb4-rdma

**Userspace RDMA over USB4 and Thunderbolt — part of [dubu-stack](https://github.com/han-minhee/dubu-stack).**

[![Part of dubu-stack](https://img.shields.io/badge/part%20of-dubu--stack-a8446c?style=flat-square)](https://github.com/han-minhee/dubu-stack)
[![crates.io](https://img.shields.io/crates/v/usb4-rdma?style=flat-square&color=a8446c)](https://crates.io/crates/usb4-rdma)
[![docs.rs](https://img.shields.io/docsrs/usb4-rdma?style=flat-square&color=3f3f46)](https://docs.rs/usb4-rdma)
[![CI](https://img.shields.io/github/actions/workflow/status/han-minhee/usb4-rdma/ci.yml?branch=main&style=flat-square&label=CI)](https://github.com/han-minhee/usb4-rdma/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-3f3f46?style=flat-square)](https://han-minhee.github.io/usb4-rdma/)
[![License: MIT](https://img.shields.io/badge/license-MIT-52525b?style=flat-square)](LICENSE)

[Docs](https://han-minhee.github.io/usb4-rdma/) · [Quickstart](docs/QUICKSTART.md) · [Rust SDK](crates/README.md) · [Architecture](docs/ARCHITECTURE.md) · [Benchmarks](benchmarks/README.md) · [dubu-stack](https://han-minhee.github.io/dubu-stack/)

</div>

---

One daemon per host selects USB4STREAM on Linux, Thunderbolt RDMA on macOS, or USB4-IP across platforms. It can split traffic across multiple cables.

## Install v0.1.3

Add the Rust SDK to your project:

```sh
cargo add usb4-rdma
```

Install the CLI and daemon (Rust 1.100+ and a C toolchain):

```sh
cargo install usb4-rdma-ctl --version 0.1.3 --locked
```

[SDK on crates.io](https://crates.io/crates/usb4-rdma/0.1.3) · [SDK API on docs.rs](https://docs.rs/usb4-rdma/0.1.3/usb4_rdma/) · [CLI on crates.io](https://crates.io/crates/usb4-rdma-ctl/0.1.3) · [Linux bundle](docs/RELEASE.md#install-the-linux-bundle) · [Local emulation](docs/QUICKSTART.md#local-emulation)

![Clients and adapters use local IPC. The daemons communicate over USB4STREAM.](docs/usb4-rdma-topology.svg)

## Quickstart

For a single machine, try [local emulation](docs/QUICKSTART.md#local-emulation). For two Linux hosts with USB4STREAM, follow these steps.

1. [Install the daemon and CLI](docs/QUICKSTART.md#1-install) on both hosts.
2. Connect the cables. Run `sudo "$(command -v usb4-rdma-ctl)" init --apply` on host A, then run the printed peer command on host B.
3. Start `usb4-rdmad` on host A and `usb4-rdmad -n 1` on host B. Check `usb4-rdma-ctl monitor --links`.

## Interfaces

| Interface | Use |
| --- | --- |
| [Rust SDK](crates/README.md) | Tagged messaging, registered memory, and one-sided reads/writes |
| [Libfabric / Open MPI](docs/MPI.md) | Host messaging and RMA through the `usb4` provider |
| [NCCL / RCCL](docs/ROCM.md) | GPU collectives with launchers for vLLM and SGLang |
| [llama.cpp](adapters/llama-rpc/README.md) | Distributed inference through the ggml-rpc adapter |

## Performance

Dual 40 Gbit/s USB4 vs 10 GbE TCP on two Ryzen AI Max+ 395 hosts (v0.1.0).

| Workload | 10 GbE TCP | Single USB4 | Dual USB4 |
| --- | ---: | ---: | ---: |
| 16 MiB combined full-duplex goodput | 16.31 Gbit/s | 42.00 Gbit/s | 76.46 Gbit/s |
| 16 MiB one-way goodput (write / read) | 9.37 Gbit/s | 20.94 / 21.96 Gbit/s | 38.44 / 40.65 Gbit/s |
| 64 B ping-pong half-RTT (p50) | 34.90 µs | 6.0–6.7 µs | 6.69 µs |
| 1 MiB host `f32` SUM AllReduce (p50) | 1,270.5 µs | 460.3 µs | 299.1 µs |

[Benchmark results](benchmarks/README.md) · [Single-cable data](docs/PERFORMANCE_GOALS.md)
<!-- /performance -->

## Part of dubu-stack

`usb4-rdma` is the multi-node USB4 transport layer for [dubu-stack](https://github.com/han-minhee/dubu-stack), a pure-Rust local AI inference engine. See the [dubu-stack docs](https://han-minhee.github.io/dubu-stack/) and the [multi-node USB4 guide](https://han-minhee.github.io/dubu-stack/docs/usb4/) to split models across connected hosts.

| Repo | Role |
| --- | --- |
| `usb4-rdma` | Userspace RDMA transport over USB4 and Thunderbolt (`usb4-rdmad`, `usb4-rdma-ctl`) |
| `dubu-stack` | Pure-Rust inference runtime, OpenAI/Responses/Realtime/Media server, quantizer, catalog, cluster |
| `dubu-kimchi` | Unified user app: coding agent, deep research, and WebUI/TUI studio |
| `dubu-jjigae` | Pure-Rust Heretic / behavioral calibration and abliteration pipeline |
| `dubu-elastic` | Python/PyTorch research lab: architecture, distillation, Engram grafting, macro benchmarks |
| `dubu-verify` | Pure-Rust and Lean 4 kernel/CubeCL/runtime verification pipeline |

## Documentation

| Topic | Guide |
| --- | --- |
| Setup & emulation | [Quickstart](docs/QUICKSTART.md) · [Development](docs/DEVELOPMENT.md) |
| Architecture | [Overview](docs/ARCHITECTURE.md) · [Wire protocol](docs/PROTOCOL.md) · [Memory ownership](docs/MEMORY.md) |
| Performance & releases | [Benchmarks](benchmarks/README.md) · [Release](docs/RELEASE.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Citation](#citation) |

## Citation

If you use `usb4-rdma` in your research or software, please cite it using [CITATION.cff](CITATION.cff) or the following BibTeX entry:

```bibtex
@software{han_2026_usb4_rdma,
  author = {Han, Minhee},
  title  = {{usb4-rdma}: Userspace RDMA over Direct USB4 and Thunderbolt Cables},
  year   = {2026},
  url    = {https://github.com/han-minhee/usb4-rdma}
}
```

## License

Licensed under the [MIT License](LICENSE).
