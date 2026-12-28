# Benchmarks

[![Part of dubu-stack](https://img.shields.io/badge/part%20of-dubu--stack-a8446c?style=flat-square)](https://github.com/han-minhee/dubu-stack)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-3f3f46?style=flat-square)](https://han-minhee.github.io/usb4-rdma/)

Measured `usb4-rdma` results across host RDMA, GGML RPC, Open MPI, RCCL, and two-host inference. See [benchmark commands](../docs/BENCHMARK.md) to reproduce these runs.

## Current benchmarks

Results for v0.1.0.

### Host RDMA and 10 GbE TCP

Two Ryzen AI Max+ 395 hosts, 40 Gbit/s USB4 cables (2 streams/cable, busy poll). [Receipt](results/host-rdma.json) · [Single-cable data](../docs/PERFORMANCE_GOALS.md)

| Metric | 10 GbE TCP | Single USB4 | Dual USB4 |
| --- | ---: | ---: | ---: |
| 64 B ping-pong half-RTT p50 | 34.90 µs | 6.0–6.7 µs | 6.69 µs |
| 64 B RDMA write / read completion p50 | — | 11.1–12.5 / 10.1–11.0 µs | 12.04 / 11.47 µs |
| 64 KiB RDMA write / read completion p50 | — | — | 49.24 / 47.68 µs |
| 16 MiB one-way write / read goodput | 9.37 Gbit/s | 20.94 / 21.96 Gbit/s | 38.44 / 40.65 Gbit/s |
| 16 MiB combined full-duplex goodput | 16.31 Gbit/s | 42.00 Gbit/s | 76.46 Gbit/s |
| 1 MiB host `f32` SUM AllReduce p50 | 1,270.5 µs | 460.3 µs | 299.1 µs |

### USB4 GGML RPC byte stream

Four-stream fabric, CRC32-checked exchanges. [Receipt](results/rpc-stream.json)

| Metric | Median |
| --- | ---: |
| 64 B RTT p50, active | **21.33 µs** (best trial `19.44 µs`) |
| 64 B RTT p50 after 10 ms idle | **63.96 µs** |
| 4 KiB RTT p50 | **27.03 µs** (`1.21 Gbit/s`) |
| 16 KiB RTT p50 | **47.06 µs** (`2.79 Gbit/s`) |
| 64 KiB RTT p50 | **80.01 µs** (`6.55 Gbit/s`) |
| 1 MiB verified goodput | **14.40 Gbit/s** |
| 16 MiB verified goodput | **15.94 Gbit/s** (best trial `16.30 Gbit/s`) |

### Native Open MPI over USB4

Open MPI 5.0.11 + libfabric 2.7.0, two hosts, four-stream fabric. [Receipt](results/native-mpi-ofi.json) · [Soak tests](results/native-mpi-stability.json)

| Metric | Dual USB4 median |
| --- | ---: |
| 8 B ping-pong half-RTT p50 | 15.04 µs |
| 8 KiB ping-pong half-RTT p50 | 26.99 µs |
| 16 MiB one-way goodput | 29.52 Gbit/s |
| 64 MiB one-way goodput | 33.17 Gbit/s |

### Dual-GPU llama.cpp serving

Qwen3.8 Flash Next (`IQ4_NL`, layer-split) on two Radeon 8060S GPUs (`llama.cpp` `0a06981`). [Receipt](results/llama-serving-qwen-flash-next-q8-kv.json)

#### Suite 1: 32K single-slot serving (`-c 32768 -np 1`)

| Prompt tokens | RPC transport | Prefill (tok/s) | Decode (tok/s) | TTFT p50 (s) |
| ---: | --- | ---: | ---: | ---: |
| 512 | Stock llama.cpp RPC over 10 GbE | 402.01 | 20.68 | 1.275 |
| 512 | USB4 RDMA over two cables | **416.70** | **21.11** | **1.230** |
| 30,720 | Stock llama.cpp RPC over 10 GbE | 552.48 | 17.48 | 55.614 |
| 30,720 | USB4 RDMA over two cables | **580.00** | **17.75** | **52.976** |

#### Suite 2: High-concurrency batched serving (`-c 16384 -np 8`)

| Prompt tokens | Concurrency | 10 GbE TTFT p50 | USB4 TTFT p50 | 10 GbE aggregate | USB4 aggregate |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 0.493 s | **0.484 s** | 18.01 tok/s | **18.42 tok/s** |
| 128 | 4 | **1.070 s** | 1.275 s | 40.68 tok/s | **41.95 tok/s** |
| 128 | 8 | **1.722 s** | 2.242 s | 43.66 tok/s | **44.83 tok/s** |
| 1,024 | 4 | 6.883 s | **6.624 s** | 21.84 tok/s | **22.62 tok/s** |
| 1,024 | 8 | 12.537 s | **9.889 s (−21.1%)** | 21.92 tok/s | **22.97 tok/s (+4.8%)** |

### ROCm RCCL

Two-rank BF16 AllReduce. [8 KiB](results/rccl-link-8kib.png) · [16 MiB](results/rccl-link-16mib.png) · [Link receipt](results/link-profile.json) · [Suite receipt](results/rccl.json)

| Condition | 8 KiB p50 | 8 KiB p99 | 16 MiB p50 |
| --- | ---: | ---: | ---: |
| 10 GbE | 0.179 ms | **0.564 ms** | 16.11 ms |
| 1 cable, 2 streams | 0.284 ms | 0.835 ms | 11.93 ms |
| 2 cables, readiness | 0.291 ms | 1.205 ms | 11.90 ms |
| 2 cables, busy polling | 0.193 ms | 1.628 ms | **10.78 ms** |

### Two-host ROCm inference

[Qwen TTFT](results/llm-qwen-ttft.png) · [Qwen throughput](results/llm-qwen-throughput.png) · [Gemma TTFT](results/llm-gemma-ttft.png) · [Gemma throughput](results/llm-gemma-throughput.png) · [LLM benchmark receipts](results/llm.json)

SGLang `TP=2` (`--disable-custom-all-reduce`, 64 output tokens, 4 USB4 streams):

| Model & prompt tokens | Concurrency | 10 GbE TTFT | USB4 TTFT | 10 GbE | USB4 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Qwen Flash Next (dummy), 32 | 1 | 0.26 s | **0.25 s** | **10.02 tok/s** | 9.94 tok/s |
| Qwen Flash Next (dummy), 32 | 4 | 0.54 s | **0.46 s** | 30.68 tok/s | **34.29 tok/s** |
| Qwen Flash Next (dummy), 1,024 | 1 | 1.97 s | **1.03 s** | 7.82 tok/s | **8.85 tok/s** |
| Qwen Flash Next (dummy), 1,024 | 4 | 5.90 s | **2.67 s** | 15.43 tok/s | **23.94 tok/s** |
| Gemma 4 31B BF16, 24 | 1 | **0.32 s** | 0.34 s | **5.64 tok/s** | 5.07 tok/s |
| Gemma 4 31B BF16, 1,088 | 1 | 2.74 s | **2.23 s** | 4.10 tok/s | **4.36 tok/s** |
| Gemma 4 31B BF16, 24 | 4 | **0.65 s** | 0.69 s | **21.71 tok/s** | 14.46 tok/s |

To regenerate charts: `.venv/bin/pip install matplotlib==3.11.2 && for p in benchmarks/plot*.py; do .venv/bin/python "$p"; done`.
