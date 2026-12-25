# Userspace Performance & Latency Goals

These targets use the measured `USB4STREAM` ceiling. Two 40 Gbit/s USB4 Gen3x2 links carry up to `76.38 Gbit/s` per direction after 128b/132b and 256/260 framing.

## Hardware & Kernel Ceiling (`USB4STREAM`)

Measured directly on `/dev/tbstream*` with [`benchmarks/stream-roofline.c`](../benchmarks/stream-roofline.c) (`ring_size=256`, `throttling=0`, `busy_poll=1`). [Device run receipt](../benchmarks/results/usb4stream-device.json)

- **Unidirectional 4-stream bulk (`256 KiB` blocks)**: `5.36 GB/s` TX / `5.47 GB/s` RX (`42.9–43.8 Gbit/s`), `5.20 GB/s` at `32 KiB` blocks.
- **Per-cable 2-stream bulk**: ~`2.68 GB/s` unidirectional, ~`5.0+ GB/s` full duplex.
- **64 B raw ping-pong half-RTT (`--busy-poll`)**: `7.17 µs` p50 / `8.54 µs` p99.
- **4 KiB raw ping-pong half-RTT (`--busy-poll`)**: `11.51 µs` p50 / `13.55 µs` p99.

Linux `USB4STREAM` copies through kernel DMA pages on `read()` and `write()`. Above that boundary, reduce copies, wakeups, round trips, lock contention, and syscalls.

## Target Goals (Dual-Cable 4-Stream `--backend usb4-busy-poll`, CRC32-Verified)

| Layer / Workload | Target |
| --- | ---: |
| **Host RDMA Latency** | |
| 64 B `rdma_write` full RTT (p50 / p99) | **≤ 11.5 µs / ≤ 16 µs** |
| 64 B `rdma_read` full RTT (p50 / p99) | **≤ 11.5 µs / ≤ 16 µs** |
| 64 B `rdma_send_recv` half-RTT (p50 / p99) | **≤ 11.0 µs / ≤ 16 µs** |
| 4 KiB `rdma_write` full RTT (p50 / p99) | **≤ 15.0 µs / ≤ 19 µs** |
| 64 KiB `rdma_write` full RTT (p50 / p99) | **≤ 32.0 µs / ≤ 38 µs** |
| 1 MiB `rdma_write` full RTT (p50) | **≤ 215 µs** |
| **Host RDMA Bandwidth** | |
| 64 KiB `rdma_write_uni` / `rdma_read_uni` (qd=1) | **≥ 2.2 GB/s** (sync) / **≥ 4.0 GB/s** (pipelined) |
| 1 MiB `rdma_write_uni` / `rdma_read_uni` | **≥ 4.8 GB/s** (≥ 88% ceiling) |
| 16 MiB `rdma_write_uni` / `rdma_read_uni` | **≥ 5.25 GB/s** (≥ 96% ceiling) |
| 16 MiB `rdma_duplex` (`qd=128`) | **≥ 9.6 GB/s (≥ 76.8 Gbit/s)** |
| **Host `f32` SUM AllReduce** | |
| 64 KiB (p50 / algbw) | **≤ 32 µs / ≥ 2.0 GB/s** |
| 1 MiB (p50 / algbw) | **≤ 235 µs / ≥ 4.4 GB/s** |
| 4 MiB (p50 / algbw) | **≤ 920 µs / ≥ 4.5 GB/s** |
| **Native Open MPI / OFI (`usb4-ofi-provider`)** | |
| 8 B / 8 KiB half-RTT (p50 / p99) | **≤ 15 / 25 µs** (8 B), **≤ 22 / 35 µs** (8 KiB) |
| 64 KiB half-RTT (p50 / p99) | **≤ 38 / 55 µs** |
| 16 MiB / 64 MiB one-way goodput | **≥ 2.35 GB/s** (1c) / **≥ 4.5 GB/s** (2c) |
| OFI Host RMA 4 MiB write / read | **≥ 2.1 GB/s** (1c) / **≥ 4.0 GB/s** (2c) |
| **NCCL / RCCL Net v12 (`usb4-nccl-net`)** | |
| Host net v12 64 B / 8 KiB / 64 KiB half-RTT (p50) | **≤ 11.5 / 18 / 32 µs** |
| Host net v12 16 MiB uni / duplex (1c) | **≥ 2.35 GB/s uni / ≥ 4.6 GB/s duplex** |
| ROCm RCCL BF16 AllReduce 8 KiB (p50 / p99) | **≤ 120 / ≤ 220 µs** |
| ROCm RCCL BF16 AllReduce 16 MiB (p50) | **≤ 5.8 ms** |
| **`ggml-rpc` (`usb4-llama-rpc`)** | |
| Small decode RPC (64 B / 4 KiB) RTT (active) | **≤ 13.5 / ≤ 22 µs** (`perf`) / **≤ 22 µs** (`power`) |
| Small decode RPC (64 B) RTT after 10 ms idle | **≤ 30 / ≤ 45 µs** |
| Large tensor load (1 MiB / 16 MiB) throughput (1c / 2c) | **≥ 2.25 GB/s** (1c) / **≥ 4.25 GB/s (34 Gb/s)** (2c wire) |
| **Qwen3.8 Flash Next Serving (`llama.cpp` layer-split, Q8_0 KV)** | |
| 32K single-slot (`prompt=30,720`, `c=1`) prefill / decode | **≥ 575 / ≥ 17.7 tok/s** (exceed 10 GbE across all cells) |
| Batched serving (`prompt=1,024`, `c=8`) TTFT / aggregate | **≥ 15% lower TTFT** and **higher tok/s** vs 10 GbE TCP |

## Single-Cable Scaling Expectations (2 Streams on 1 × 40 Gbit/s Link)

When running on a single 40 Gbit/s USB4 cable (`--streams-per-cable 2`), latency targets remain identical for ≤ 32 KiB messages (since 32 KiB fits in 1 frame on 1 link), while bulk bandwidth targets scale to 50% of the dual-cable line rate (~`2.6 GB/s` unidirectional, ~`4.8–5.2 GB/s` full duplex, ≥ `2.0 GB/s` OFI/MPI and net v12 unidirectional, ≥ `1.8 GB/s` `ggml-rpc` large tensor transfers).

## Measured Single-Cable Userspace Results (`--streams-per-cable 2 --backend usb4-busy-poll --queue-depth 128`)

Measured on healthy single 40 Gbit/s Gen3x2 hardware (`2` stream pairs, payload integrity & balanced link counters verified):

| Layer / Workload | Measured |
| --- | ---: |
| **Host RDMA Latency** | |
| 64 B `rdma_write` full RTT (p50 / p99) | **11.1–12.5 / 15.6–18.4 µs** |
| 64 B `rdma_read` full RTT (p50 / p99) | **10.1–11.0 / 15.4–16.1 µs** |
| 64 B `rdma_send_recv` half-RTT (p50 / p99) | **6.0–6.7 / 11.7–14.6 µs** |
| 256 B `rdma_send_recv` half-RTT (p50 / p99) | **5.6–6.4 / 7.5–8.0 µs** |
| 4 KiB `rdma_send_recv` half-RTT (p50 / p99) | **10.8–12.2 / 13.4–18.0 µs** |
| 16 KiB `rdma_send_recv` half-RTT (p50) | **22.0–25.3 µs** |
| **Host RDMA Bandwidth & AllReduce** | |
| 1 MiB `rdma_duplex` | **4.974 GB/s (39.80 Gb/s)** |
| 4 MiB `rdma_duplex` | **5.336 GB/s (42.69 Gb/s)** |
| 16 MiB `rdma_write_uni` / `rdma_read_uni` | **2.618 / 2.745 GB/s** |
| 16 MiB `rdma_duplex` | **5.250 GB/s (42.00 Gb/s)** |
| `f32` SUM AllReduce 64 KiB (p50 / algbw) | **47.2 µs / 1.403 GB/s** |
| `f32` SUM AllReduce 1 MiB (p50 / algbw) | **460.3 µs / 2.305 GB/s** |
| `f32` SUM AllReduce 4 MiB (p50 / algbw) | **1,937.4 µs / 2.205 GB/s** |
| **Native Open MPI / OFI (`usb4-ofi-provider`)** | |
| 8 B half-RTT (p50 / p99) | **11.08 / 25.01 µs** |
| 8 KiB half-RTT (p50 / p99) | **20.91 / 31.82 µs** |
| 64 KiB half-RTT (p50) | **65.67–70.35 µs** |
| 64 MiB one-way goodput | **2.338–2.463 GB/s (18.70–19.71 Gb/s)** |
| OFI Host RMA 4 MiB write / read | **1.686–1.702 / 1.693–1.917 GB/s** |
| **NCCL / RCCL Net v12 (`usb4-nccl-net`, host MR)** | |
| 64 B / 8 KiB half-RTT (p50) | **6.09 / 16.86 µs** |
| 16 MiB one-way goodput | **2.100–2.267 GB/s (16.80–18.13 Gb/s)** |
| **`ggml-rpc` (`usb4-llama-rpc`)** | |
| 64 B / 4 KiB active RTT (p50) | **10.13–11.60 / 19.66–20.74 µs** |
| 64 B RTT after 10 ms idle (p50 / p99) | **27.27–45.98 / 55.86 µs** |
| 16 MiB tensor load throughput | **1.972–2.060 GB/s (15.78–16.48 Gb/s)** |

For current dual-cable figures, see the [benchmark results](../benchmarks/README.md#current-benchmarks).

## Measured Heterogeneous Linux ↔ macOS USB4-IP Results

Measured on a physical USB4 Gen2x2 cable (`10 Gb/s × 2 lanes = 20 Gb/s` per direction, MTU `1500`, Linux host AMD Strix Halo Fedora 44 / Linux `7.3.10` ↔ macOS host Apple M4 MacBook Air `Mac16,12` / macOS `27.0.1`, macOS node `0` listener and Linux node `1` client, CRC32 `verify` `13/13` PASS, exact symmetric per-lane counters).

| Metric | Raw TCP (uncontended) | Baseline (`32e072a`, 1 lane) | Optimized (`ab-sock-s2`, uncontended) | Final defaults (`final-opt`, contended\*) |
| --- | ---: | ---: | ---: | ---: |
| 64 B `rdma_send_recv` half-RTT (p50 / p99) | 65.6 / 131.5 µs | 66.5 / 152.4 µs | **64.8 / 78.1 µs** | 71.2 / 118.0 µs |
| 64 B `rdma_write` full RTT (p50 / p99) | — | 132.0 / 329.7 µs | 132.6 / 1086.7 µs | **130.4 / 158.4 µs** |
| 64 B `rdma_read` full RTT (p50 / p99) | — | 132.5 / 269.4 µs | **131.3 / 147.9 µs** | 129.1 / 184.0 µs |
| 4 KiB `rdma_send_recv` half-RTT (p50 / p99) | 67.2 / 328.8 µs | 66.6 / 423.5 µs | **65.8 / 80.9 µs** | 68.6 / 130.4 µs |
| 64 KiB `rdma_write` full RTT (p50) | 130.7 µs (echo half-RTT) | 250.4 µs | **132.9 µs** | 136.3 µs |
| 16 MiB `rdma_write_uni` (`i=8`) | 1.391 GB/s (`i=1`) | 1.248 GB/s | 1.343 GB/s | **1.372 GB/s** |
| 16 MiB `rdma_read_uni` (`i=8`) | — | 1.944 GB/s | **2.026 GB/s** | 1.290 GB/s |
| 16 MiB `rdma_duplex` (`i=8`) | 2.188 GB/s (`i=1`) | 1.876 GB/s (15.01 Gb/s) | **2.709 GB/s (21.67 Gb/s)** | 2.408 GB/s (19.27 Gb/s) |
| `f32` SUM AllReduce 4 MiB (p50 / algbw) | — | 5,150.8 µs / 0.761 GB/s | 5,132.7 µs / **0.869 GB/s** | 5,721.7 µs / 0.769 GB/s |
| Mixed 4 MiB bulk + 64 B lat (p50 / p99) | — | 1,047.5 / 5,046.7 µs | **217.3 / 4,040.5 µs** | 381.0 / 3,411.9 µs |
| Mixed 4 MiB bulk + 4 KiB lat (p50 / p99) | — | 974.2 / 5,367.4 µs | **328.9 / 4,250.0 µs** | 817.5 / 3,805.4 µs |
| Idle-wake 64 B after 10 ms (p50 / p99) | — | 120.5 / 875.9 µs | 96.7 / 407.9 µs | **94.7 / 126.7 µs** |

\*`final-opt` ran with out-of-the-box defaults (no flags/env, node `0` without `--peer`) while an unrelated `rustc` build held 100% of one CPU core on the macOS host (load avg `4.55`); in that same run raw `tcp_uni` / `tcp_duplex` dropped to `1.137 / 1.714 GB/s`, so `usb4-rdma` duplex (`2.408 GB/s`) still outperformed raw TCP duplex by `+40%`. Note: native macOS `AppleThunderboltRDMA.kext` uses XDomain protocol `0xFA57` v1 over Thunderbolt NHI DMA rings (not RoCEv2 over `bridge0`/`en1`, not Linux `USB4STREAM`), and `rdma_ctl enable` is gated to TB5 Macs on stock macOS while stock Linux lacks a `0xFA57` `libibverbs` provider; therefore heterogeneous Linux ↔ macOS links on stock OSes run over `usb4-ip`.

### Paired Express Control Socket A/B (idle macOS host)

Measured back-to-back on the same `20 Gb/s` Gen2x2 cable (MTU `1500`) with the macOS host idle (load avg `1.75–1.94`; Linux load avg `13.7–14.0`). Each lane keeps one OS worker thread (`dual_tcp_worker_loop`) servicing a bulk TCP socket (`4 MiB` stepped buffers, `TCP_NOTSENT_LOWAT=256 KiB`) and a paired express TCP socket (`512 KiB` stepped buffers, no `TCP_NOTSENT_LOWAT`) backed by an independent `ctrl_rx_slots` ring (`CTRL_RING_CAP = 32`).

| Metric | Baseline (`32e072a`, 1 lane) | Single-socket 2-lane (`p2-clean-single-s2`) | Dual-socket shared RX (`p2-clean-express-s2`) | Dual-socket `ctrl_rx_slots` (3-run median) |
| --- | ---: | ---: | ---: | ---: |
| 64 B `rdma_write` full RTT (p50 / p99) | 132.0 / 329.7 µs | 130.9 / 292.1 µs | 131.1 / 259.2 µs | 131.8 / 264 µs |
| 64 B `rdma_send_recv` half-RTT (p50) | 66.5 µs | 65.5 µs | **65.1 µs** | 66.1 µs |
| 64 KiB `rdma_write` full RTT (p50) | 250.4 µs | **130.8 µs** | 137.6 µs | 133.4 µs |
| 16 MiB `rdma_write_uni` (`i=1`) | 1.282 GB/s | 1.332 GB/s | **1.343 GB/s** | 1.231 GB/s |
| 16 MiB `rdma_read_uni` (`i=1`) | 1.774 GB/s | 1.858 GB/s | **2.005 GB/s** | 1.901 GB/s |
| 16 MiB `rdma_duplex` (`i=1`) | 1.853 GB/s | 1.730 GB/s | **2.218 GB/s** | 2.032 GB/s |
| 16 MiB `rdma_duplex` (`i=8`) | 1.876 GB/s (15.01 Gb/s) | 2.688 GB/s (21.50 Gb/s) | **2.790 GB/s (22.32 Gb/s)** | 2.490 GB/s (peak `2.614`) |
| `f32` SUM AllReduce 4 MiB (p50) | 5,150.8 µs | 5,041.4 µs | **4,473.4 µs** | 4,530 µs |
| Mixed 4 MiB + 64 B lat (p50 / p99) | 1,047.5 / 5,046.7 µs | 581.4 / 2,791.7 µs | **308.0** / 2,825.7 µs | 321.8 / 3,464 µs (best `1,447`) |
| Mixed 4 MiB + 4 KiB lat (p50 / p99) | 974.2 / 5,367.4 µs | 439.1 / 4,772.6 µs | **322.0** / 5,225.2 µs | 322.3 / **2,492 µs** (best `1,530`) |
| Idle-wake 64 B after 10 ms (p50 / p99) | 120.5 / 875.9 µs | 60.3 / 123.3 µs | **60.0 / 116.1 µs** | 60.8 / 170 µs |

CRC32 `verify` passed `13/13` checks with exact symmetric per-lane counters; zero-config `--backend auto` (node `0` without `--peer`) also negotiated 2 dual-socket lanes cleanly (`Mix64` `326.1 / 2,192.9 µs`, `Mix4K` `301.3 / 1,793.8 µs`). In `p2-clean-express-s2`, raw TCP `tcp_uni` / `tcp_duplex` in the same run measured `1.274 / 1.933 GB/s`, so `usb4-rdma` duplex (`2.790 GB/s`) outperformed raw TCP duplex by `+44%`.

## Profiling & Measurement Methodology

1. **Microbenchmarks & End-to-End Suites**:
   - `usb4-rdma-ctl bench` (host `rdma_write`, `rdma_read`, `rdma_send_recv`, `rdma_write_uni`, `rdma_read_uni`, `rdma_duplex`, `f32` SUM AllReduce).
   - `benchmarks/mpi-qualify.c` (`--correctness`, `--bench`) and `adapters/ofi/rma-test.c` for Libfabric / Open MPI.
   - Standalone host net v12 (`libusb4_net.so`) and `ggml-rpc` (`libusb4_rpc.so`) latency & bandwidth harnesses.
2. **CPU & Syscall Profiling**:
   - `perf record -F 999 -g` and `perf stat` on `usb4-rdmad` during steady-state 64 B latency and 16 MiB duplex transfers, inspecting top hotspots, IPC, cache misses, and context switches.
3. **Correctness & Counter Gates**:
   - Every measurement enforces payload CRC32 or element-wise verification and verifies balanced per-link daemon payload counters via `usb4-rdma-ctl monitor --links`.
