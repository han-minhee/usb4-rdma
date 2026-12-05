# Benchmarks

See [benchmark commands](../docs/BENCHMARK.md) to reproduce these runs.

## December 5, 2026

### Host RDMA and 10 GbE TCP

Measured at `usb4-rdma` commit `9c71d8b` between two Ryzen AI Max+ 395 / Radeon 8060S hosts. The USB4 fabric used two 40 Gbit/s cables, two streams per cable, busy polling, 256-entry hardware rings, and fabric queue depth 128. Each of three trials used 30 warmup and 300 measured iterations per latency cell, and a 512 MiB target per bandwidth direction. The table reports the median across the three trials. [Run receipt and per-stream counters](results/transport-20261205.json)

| Metric | Dual USB4 | 10 GbE TCP |
| --- | ---: | ---: |
| 64 B ping-pong half-RTT p50 | 6.69 µs | 34.90 µs |
| 64 B RDMA write / read completion p50 | 12.04 / 11.47 µs | — |
| 64 KiB RDMA write / read completion p50 | 49.24 / 47.68 µs | — |
| 16 MiB one-way write / read goodput | 38.44 / 40.65 Gbit/s | 9.37 Gbit/s |
| 16 MiB combined full-duplex goodput | 76.46 Gbit/s | 16.31 Gbit/s |
| 1 MiB host `f32` SUM AllReduce p50 | 299.1 µs | 1,270.5 µs |

The USB4 duplex result ranged from 72.90 to 76.63 Gbit/s. All three trials completed the RDMA CRC32 and AllReduce value checks. Each USB4 stream's sent bytes matched its peer's received bytes.

### USB4 GGML RPC byte stream

Three trials per setting on the same four-stream fabric, with 100 measured CRC32-checked exchanges per cell. Values are medians across trials. Round-trip timing includes the peer's CRC32 response. The payload counters matched all warmup and measured bytes in each direction. [Run receipt](results/rpc-stream-20261205.json)

| Metric | One send window | Two pipelined send windows |
| --- | ---: | ---: |
| 64 B RTT p50, active | 24.16 µs | 25.20 µs |
| 64 B RTT p50 after 10 ms idle | 53.38 µs | 57.21 µs |
| 16 MiB verified goodput | 16.10 Gbit/s | 16.74 Gbit/s |

### Native Open MPI over USB4

Open MPI 5.0.11 with libfabric 2.7.0 and one rank per host on the four-stream fabric. Two timed trials exited cleanly after verifying the received data. [Run receipt](results/native-mpi-20261205.json)

| Metric | Dual USB4 median |
| --- | ---: |
| 8 B ping-pong half-RTT p50 | 15.04 µs |
| 8 KiB ping-pong half-RTT p50 | 26.99 µs |
| 16 MiB one-way goodput | 29.52 Gbit/s |
| 64 MiB one-way goodput | 33.17 Gbit/s |

Additional USB4 trials aborted with OFI progress errors during transfer or shutdown. The 10 GbE MPI control failed to connect its ranks.

RCCL 2.30.7 selected `Usb4Rdma` on both ranks and stopped at a TCP bootstrap connection error.

### Stock llama.cpp serving

Gemma 4 31B IT Q8_0 on stock `llama-server` at upstream commit `0a06981`, built with ROCm 10.1 for Radeon 8060S. Both configurations used the same weights, F16 KV cache, four 2,048-token slots, and 64 generated tokens per request. The two-GPU run used the 1:1 layer-split setting and stock RPC over 10 GbE TCP. Each cell used one warmup burst and five timed bursts with prompt reuse disabled. [Upstream revision](https://github.com/ggml-org/llama.cpp/commit/0a069810e605f3d5486bfea489164dba46647614) · [Timing and output receipts](results/llama-serving-20261205.json)

| Prompt tokens | Concurrency | Single-GPU TTFT p50 | Two-GPU TCP TTFT p50 | Single-GPU aggregate | Two-GPU TCP aggregate |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 0.76 s | 0.78 s | 6.09 tok/s | 5.70 tok/s |
| 1,024 | 1 | 5.53 s | 4.01 s | 4.06 tok/s | 4.28 tok/s |
| 128 | 4 | 2.94 s | 2.28 s | 18.91 tok/s | 18.30 tok/s |
| 1,024 | 4 | 16.84 s | 11.33 s | 7.28 tok/s | 8.98 tok/s |

TTFT is the median client time to the first generated token. Aggregate throughput is the median burst rate, including prompt evaluation. Forty-six of 50 paired requests produced identical output token sequences. The receipt also records the server's prefill and decode rates.

## v0.1 baselines

Measured on two FEVM FAEX1 hosts (Ryzen AI Max+ 395 / Radeon 8060S) over two 40 Gbit/s USB4 Gen3x2 cables (`76.38 Gbit/s` raw line rate after framing) vs. 10 GbE TCP.

### Host RDMA and layered roofline

[One-way writes](results/roofline-write.png) · [Full duplex](results/roofline-duplex.png) · [Latency](results/roofline-latency.png) · [Goodput scaling](results/roofline-goodput-scaling.png) · [Latency scaling](results/roofline-latency-scaling.png) · [Host AllReduce](results/roofline-allreduce.png)

- **Raw `USB4STREAM` ceiling** ([stream-roofline.c](stream-roofline.c), 4 open stream pairs): **5.36 GB/s TX / 5.47 GB/s RX** (`42.9–43.8 Gbit/s`) at 256 KiB, **5.20 GB/s** (`41.6 Gbit/s`) at 32 KiB, and **7.17 µs** 64 B half-RTT (`--busy-poll`).
- **Four-stream RDMA (`--backend usb4-busy-poll`, 32 KiB striping, CRC32-verified)** ([roofline-20261125.json](results/roofline-20261125.json)):

| Metric | Dual USB4 (4 streams) | 10 GbE TCP |
| --- | ---: | ---: |
| `rdma_write` / `rdma_read` / `send_recv` 64 B p50 | **13.6 / 13.1 / 17.3 µs** | 33.8 µs (ping-pong) |
| `rdma_write` 64 KiB p50 | **53.3 µs** | 204.8 µs |
| `rdma_write_uni` / `rdma_read_uni` 64 KiB | **1.516 / 1.551 GB/s** | 1.164 GB/s / — |
| `rdma_duplex` 1 MiB (`qd=128`) | **8.436 GB/s** (67.49 Gbit/s) | 0.587 GB/s (4.70 Gbit/s) |
| `rdma_write_uni` / `rdma_read_uni` 16 MiB | **5.239 / 5.276 GB/s** | 1.174 GB/s / — |
| `rdma_duplex` 16 MiB (`qd=128`) | **9.227 GB/s** (73.81 Gbit/s) | 0.587 GB/s (4.69 Gbit/s) |
| Host `f32` AllReduce 64 KiB p50 / algbw | **44.7 µs** / **1.46 GB/s** | 249.2 µs / 0.25 GB/s |
| Host `f32` AllReduce 1 MiB p50 / algbw | **293.9 µs** / **3.55 GB/s** | 3,609.3 µs / 0.29 GB/s |
| Host `f32` AllReduce 4 MiB p50 / algbw | **1,303.6 µs** / **3.24 GB/s** | 14,276.0 µs / 0.29 GB/s |

### Native MPI

[MPI goodput](results/native-mpi-goodput.png) · [MPI ping-pong](results/native-mpi-latency.png) · [Session receipts](results/native-mpi.json) · [Soak receipts](results/native-mpi-stability.json)

| Blocking one-way goodput | 10 GbE | Single USB4 | Bonded USB4 |
| --- | ---: | ---: | ---: |
| 16 MiB | 9.36 Gbit/s | 6.95–6.98 Gbit/s | **11.56 Gbit/s** (`1.64×`) |
| 64 MiB | 9.40 Gbit/s | 7.23–7.24 Gbit/s | **12.04 Gbit/s** (`1.67×`) |

Bonded 8 KiB half-RTT: `403 µs` p50 / `962 µs` p99 (`47 / 50 µs` on 10 GbE). A 4-rank 30-minute soak completed `2,197,656` verified rounds and exited nonzero in `1.91 s` on controlled peer stop.

### ROCm RCCL

[8 KiB latency](results/rccl-link-8kib.png) · [16 MiB latency](results/rccl-link-16mib.png) · [Link receipts](results/link-profile-20261125.json) · [Suite receipts](results/rccl-v01.json)

Two-rank BF16 AllReduce (Ring, Simple, 1 channel, slower rank reported):

| Condition | 8 KiB p50 | 8 KiB p99 | 16 MiB p50 |
| --- | ---: | ---: | ---: |
| 10 GbE | 0.179 ms | **0.564 ms** | 16.11 ms |
| 1 cable, 2 streams | 0.284 ms | 0.835 ms | 11.93 ms |
| 2 cables, readiness | 0.291 ms | 1.205 ms | 11.90 ms |
| 2 cables, busy polling | 0.193 ms | 1.628 ms | **10.78 ms** |

### Two-host ROCm inference

[Qwen TTFT](results/llm-v01-qwen-ttft.png) · [Qwen throughput](results/llm-v01-qwen-throughput.png) · [Gemma TTFT](results/llm-v01-gemma-ttft.png) · [Gemma throughput](results/llm-v01-gemma-throughput.png) · [Receipts](results/llm-v01.json)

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

## Single-Cable Userspace Optimization Summary (2 Streams on 1 × 40 Gbit/s Link)

Measured before/after across all four userspace layers on a single Gen3x2 cable (`--streams-per-cable 2 --backend usb4-busy-poll --queue-depth 128`, full dataset and methodology in [docs/PERFORMANCE_GOALS.md](../docs/PERFORMANCE_GOALS.md)):

| Workload | Baseline | Optimized |
| --- | ---: | ---: |
| `rdma_send_recv` 64 B half-RTT p50 / p99 | 17.9 / 49.9 µs | **6.0–6.7 / 11.7–14.6 µs** |
| `rdma_duplex` 16 MiB (`qd=128`) | 4.651 GB/s (37.20 Gb/s) | **5.250 GB/s (42.00 Gb/s)** |
| OFI / MPI 8 B half-RTT p50 / 64 MiB uni | 24.43 µs / 2.115 GB/s | **11.08 µs / 2.34–2.46 GB/s** |
| OFI Host RMA 4 MiB write / read | 0.394 / 0.419 GB/s | **1.69–1.70 / 1.69–1.92 GB/s** |
| Host Net v12 64 B p50 / 16 MiB uni | 15.75 µs / 1.823 GB/s | **6.09 µs / 2.10–2.27 GB/s** |
| `ggml-rpc` 64 B after-idle / 16 MiB tensor | 177.0 µs / 1.941 GB/s | **27.3–46.0 µs / 1.97–2.06 GB/s** |
