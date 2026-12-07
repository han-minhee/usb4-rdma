# Userspace Performance & Latency Goals

This document defines the userspace performance and latency targets for `usb4-rdma` across all supported layers, anchored to the empirical Linux `USB4STREAM` character-device ceiling on dual 40 Gbit/s USB4 Gen3x2 links (`76.38 Gbit/s` raw line rate per direction after 128b/132b + 256/260 framing).

## Hardware & Kernel Ceiling (`USB4STREAM`)

Measured directly on `/dev/tbstream*` with [`benchmarks/stream-roofline.c`](../benchmarks/stream-roofline.c) (`ring_size=256`, `throttling=0`, `busy_poll=1`):

- **Unidirectional 4-stream bulk (`256 KiB` blocks)**: `5.36 GB/s` TX / `5.47 GB/s` RX (`42.9–43.8 Gbit/s`), `5.20 GB/s` at `32 KiB` blocks.
- **Per-cable 2-stream bulk**: ~`2.68 GB/s` unidirectional, ~`5.0+ GB/s` full duplex.
- **64 B raw ping-pong half-RTT (`--busy-poll`)**: `7.17 µs` p50 / `8.54 µs` p99.
- **4 KiB raw ping-pong half-RTT (`--busy-poll`)**: `11.51 µs` p50 / `13.55 µs` p99.

Because upstream `USB4STREAM` performs kernel DMA staging copies (`StreamLink` / `UringLink` `read()` / `write()`), the objective of userspace optimization is to minimize every source of overhead *above* the character device: extra buffer copies, per-packet wake/sleep latency, protocol round-trip stalls, lock contention, and unnecessary syscalls.

## Target Goals (Dual-Cable 4-Stream `--backend usb4-busy-poll`, CRC32-Verified)

| Layer / Workload | v0.1 Baseline | Peak Userspace Goal |
| --- | ---: | ---: |
| **Host RDMA Latency** | | |
| 64 B `rdma_write` full RTT (p50 / p99) | 13.6–15.5 / 20–43 µs | **≤ 11.5 µs / ≤ 16 µs** |
| 64 B `rdma_read` full RTT (p50 / p99) | 13.1–14.1 / 25–29 µs | **≤ 11.5 µs / ≤ 16 µs** |
| 64 B `rdma_send_recv` half-RTT (p50 / p99) | 17.3–19.2 / 23–31 µs | **≤ 11.0 µs / ≤ 16 µs** |
| 4 KiB `rdma_write` full RTT (p50 / p99) | 18.4 / 21.1 µs | **≤ 15.0 µs / ≤ 19 µs** |
| 64 KiB `rdma_write` full RTT (p50 / p99) | 53.3 / 63.4 µs | **≤ 32.0 µs / ≤ 38 µs** |
| 1 MiB `rdma_write` full RTT (p50) | 246 µs | **≤ 215 µs** |
| **Host RDMA Bandwidth** | | |
| 64 KiB `rdma_write_uni` / `rdma_read_uni` (qd=1) | 1.51 / 1.55 GB/s | **≥ 2.2 GB/s** (sync) / **≥ 4.0 GB/s** (pipelined) |
| 1 MiB `rdma_write_uni` / `rdma_read_uni` | 4.26 / 4.32 GB/s | **≥ 4.8 GB/s** (≥ 88% ceiling) |
| 16 MiB `rdma_write_uni` / `rdma_read_uni` | 5.24 / 5.28 GB/s | **≥ 5.25 GB/s** (≥ 96% ceiling) |
| 16 MiB `rdma_duplex` (`qd=128`) | 9.23 GB/s (73.8 Gbit/s) | **≥ 9.6 GB/s (≥ 76.8 Gbit/s)** |
| **Host `f32` SUM AllReduce** | | |
| 64 KiB (p50 / algbw) | 44.7 µs / 1.46 GB/s | **≤ 32 µs / ≥ 2.0 GB/s** |
| 1 MiB (p50 / algbw) | 293.9 µs / 3.55 GB/s | **≤ 235 µs / ≥ 4.4 GB/s** |
| 4 MiB (p50 / algbw) | 1,303.6 µs / 3.24 GB/s | **≤ 920 µs / ≥ 4.5 GB/s** |
| **Native Open MPI / OFI (`usb4-ofi-provider`)** | *(1-cable / 2-cable baseline)* | |
| 8 B / 8 KiB half-RTT (p50 / p99) | 24.4 / 50.1 µs (8 B), 33.5 / 118.9 µs (8 KiB) | **≤ 15 / 25 µs** (8 B), **≤ 22 / 35 µs** (8 KiB) |
| 64 KiB half-RTT (p50 / p99) | 77.7 / 778.9 µs | **≤ 38 / 55 µs** |
| 16 MiB / 64 MiB one-way goodput | 1.94 / 2.12 GB/s (1c), 11.56 / 12.04 Gbit/s (2c) | **≥ 2.35 GB/s** (1c) / **≥ 4.5 GB/s** (2c) |
| OFI Host RMA 4 MiB write / read | 0.394 / 0.419 GB/s | **≥ 2.1 GB/s** (1c) / **≥ 4.0 GB/s** (2c) |
| **NCCL / RCCL Net v12 (`usb4-nccl-net`)** | *(1-cable baseline)* | |
| Host net v12 64 B / 8 KiB / 64 KiB half-RTT (p50) | 15.8 / 25.9 / 52.2 µs | **≤ 11.5 / 18 / 32 µs** |
| Host net v12 16 MiB uni / duplex (1c) | 1.823 / 3.416 GB/s (14.59 / 27.33 Gbit/s) | **≥ 2.35 GB/s uni / ≥ 4.6 GB/s duplex** |
| ROCm RCCL BF16 AllReduce 8 KiB (p50 / p99) | 193 / 1,628 µs | **≤ 120 / ≤ 220 µs** |
| ROCm RCCL BF16 AllReduce 16 MiB (p50) | 10.78 ms | **≤ 5.8 ms** |
| **`ggml-rpc` (`usb4-llama-rpc`)** | *(1-cable / 2-cable baseline)* | |
| Small decode RPC (64 B / 4 KiB) RTT (active) | 30.0 / 38.8 µs (1c), 24.2 µs (2c) | **≤ 13.5 / ≤ 22 µs** (`perf`) / **≤ 22 µs** (`power`) |
| Small decode RPC (64 B) RTT after 10 ms idle | 177.0 / 264.0 µs (p50 / p99) | **≤ 30 / ≤ 45 µs** |
| Large tensor load (1 MiB / 16 MiB) throughput (1c / 2c) | 1.730 / 1.941 GB/s (1c), 16.74 Gb/s (2c) | **≥ 2.25 GB/s** (1c) / **≥ 4.25 GB/s (34 Gb/s)** (2c wire) |
| **Qwen3.8 Flash Next Serving (`llama.cpp` layer-split, Q8_0 KV)** | *(d4d7249 2c vs 10 GbE)* | |
| 32K single-slot (`prompt=30,720`, `c=1`) prefill / decode | 509.67 / 17.74 tok/s | **≥ 575 / ≥ 17.7 tok/s** (exceed 10 GbE across all cells) |
| Batched serving (`prompt=1,024`, `c=8`) TTFT / aggregate | — | **≥ 15% lower TTFT** and **higher tok/s** vs 10 GbE TCP |

## Single-Cable Scaling Expectations (2 Streams on 1 × 40 Gbit/s Link)

When running on a single 40 Gbit/s USB4 cable (`--streams-per-cable 2`), latency targets remain identical for ≤ 32 KiB messages (since 32 KiB fits in 1 frame on 1 link), while bulk bandwidth targets scale to 50% of the dual-cable line rate (~`2.6 GB/s` unidirectional, ~`4.8–5.2 GB/s` full duplex, ≥ `2.0 GB/s` OFI/MPI and net v12 unidirectional, ≥ `1.8 GB/s` `ggml-rpc` large tensor transfers).

## Measured Single-Cable Userspace Results (`--streams-per-cable 2 --backend usb4-busy-poll --queue-depth 128`)

Measured on healthy single 40 Gbit/s Gen3x2 hardware (`2` stream pairs, payload integrity & balanced link counters verified):

| Layer / Workload | Baseline (1c) | Peak Achieved (1c) | Improvement |
| --- | ---: | ---: | ---: |
| **Host RDMA Latency** | | | |
| 64 B `rdma_write` full RTT (p50 / p99) | 13.5 / 19.9 µs | **11.1–12.5 / 15.6–18.4 µs** | **1.1–1.2×** |
| 64 B `rdma_read` full RTT (p50 / p99) | 11.6 / 16.3 µs | **10.1–11.0 / 15.4–16.1 µs** | **1.1–1.2×** |
| 64 B `rdma_send_recv` half-RTT (p50 / p99) | 17.9 / 49.9 µs | **6.0–6.7 / 11.7–14.6 µs** | **2.7–3.0× (3.4–4.3× p99)** |
| 256 B `rdma_send_recv` half-RTT (p50 / p99) | 16.5 / 23.2 µs | **5.6–6.4 / 7.5–8.0 µs** | **2.6–2.9×** |
| 4 KiB `rdma_send_recv` half-RTT (p50 / p99) | 20.5 / 24.3 µs | **10.8–12.2 / 13.4–18.0 µs** | **1.7–1.9×** |
| 16 KiB `rdma_send_recv` half-RTT (p50) | 32.1 µs | **22.0–25.3 µs** | **1.3–1.5×** |
| **Host RDMA Bandwidth & AllReduce** | | | |
| 1 MiB `rdma_duplex` | 3.736 GB/s (29.89 Gb/s) | **4.974 GB/s (39.80 Gb/s)** | **+33%** |
| 4 MiB `rdma_duplex` | — | **5.336 GB/s (42.69 Gb/s)** | **Near 1c raw ceiling** |
| 16 MiB `rdma_write_uni` / `rdma_read_uni` | 2.316 / 2.400 GB/s | **2.618 / 2.745 GB/s** | **+13% / +14%** |
| 16 MiB `rdma_duplex` | 4.651 GB/s (37.20 Gb/s) | **5.250 GB/s (42.00 Gb/s)** | **+13%** |
| `f32` SUM AllReduce 64 KiB (p50 / algbw) | 50.7 µs / 1.293 GB/s | **47.2 µs / 1.403 GB/s** | **+8.5%** |
| `f32` SUM AllReduce 1 MiB (p50 / algbw) | 524.9 µs / 1.989 GB/s | **460.3 µs / 2.305 GB/s** | **+16%** |
| `f32` SUM AllReduce 4 MiB (p50 / algbw) | 2,287.2 µs / 1.824 GB/s | **1,937.4 µs / 2.205 GB/s** | **+21%** |
| **Native Open MPI / OFI (`usb4-ofi-provider`)** | | | |
| 8 B half-RTT (p50 / p99) | 24.43 / 50.13 µs | **11.08 / 25.01 µs** | **2.2×** |
| 8 KiB half-RTT (p50 / p99) | 33.53 / 118.94 µs | **20.91 / 31.82 µs** | **1.6× p50 / 3.7× p99** |
| 64 KiB half-RTT (p50) | 77.66 µs | **65.67–70.35 µs** | **1.1–1.2×** |
| 64 MiB one-way goodput | 2.115 GB/s (16.92 Gb/s) | **2.338–2.463 GB/s (18.70–19.71 Gb/s)** | **+11–16%** |
| OFI Host RMA 4 MiB write / read | 0.394 / 0.419 GB/s | **1.686–1.702 / 1.693–1.917 GB/s** | **4.3× / 4.0–4.6×** |
| **NCCL / RCCL Net v12 (`usb4-nccl-net`, host MR)** | | | |
| 64 B / 8 KiB half-RTT (p50) | 15.75 / 25.85 µs | **6.09 / 16.86 µs** | **2.6× / 1.5×** |
| 16 MiB one-way goodput | 1.823 GB/s (14.59 Gb/s) | **2.100–2.267 GB/s (16.80–18.13 Gb/s)** | **+15–24%** |
| **`ggml-rpc` (`usb4-llama-rpc`)** | | | |
| 64 B / 4 KiB active RTT (p50) | 30.00 / 38.81 µs | **10.13–11.60 / 19.66–20.74 µs** | **2.6–3.0× / 1.9–2.0×** |
| 64 B RTT after 10 ms idle (p50 / p99) | 176.95 / 263.98 µs | **27.27–45.98 / 55.86 µs** | **3.8–6.5× p50 / 4.7× p99** |
| 16 MiB tensor load throughput | 1.941 GB/s (15.53 Gb/s) | **1.972–2.060 GB/s (15.78–16.48 Gb/s)** | **+2–6%** |

### Key Optimizations Implemented

- **Wave 1 (HAL, IPC & Reactor)**: Zero-copy TX (`write`/`writev` out of `DirectTxSlot`) and 8 × 526 KiB zero-copy RX slab ring in `usb4-stream-hal`; adaptive `spin_loop` backoff (eliminating Zen 5 `PAUSE` contention); `FxHash` (`FastMap`) + `MrTable` last-`rkey` cache; 2-FD `SCM_RIGHTS` `eventfd` wakeup (`wake_efd`) removing sleep-poll tail latency; controller-interleaved `peer_ports` striping (`> 32 KiB`). Reduced `Service::tick` CPU share from `10.72%` to `1.38%` and eliminated spurious daemon context switches (`22` total over 2 s saturated 42 Gbit/s duplex).
- **Wave 2 (Eager & Pipelined Wire)**: `FLAG_EAGER <= 16 KiB` inline 1-RTT two-sided path in control queues (with payload byte accounting and strict FIFO ordering), 4-window (`4 × 1 MiB`) pipelined multi-window transfers for registered MRs, pipelined multi-window `RDMA_WRITE_WITH_IMM` with ordered fence, `Vec<PendingOp>` client tracking, and copy-free AllReduce summation.
- **Wave 3 (OFI `tagged/` Engine)**: Zero-bounce direct-match for `Kind::Eager` into pre-posted receives (preserving strict unmatched-offer FIFO), piggybacked `ack_eager` flow control, 16-step `drive_step`, `8 MiB` bulk staging slots, and up to `4 MiB` `RmaWrite`/`RmaResult` bulk RMA frames.
- **Wave 4 (GPU/Net v12 Staging & `ggml-rpc`)**: Thread-local device cache (`ensure_device`) + `STAGING_SLOTS = 8` in `usb4-gpu-staging`, lazy registered `2 × 16 MiB` host `StagePool` in `usb4-nccl-net` (`1 MiB < size <= 16 MiB`) with transparent `1 MiB` fallback and 50 ms `last_alive`, and `8 MiB` `tx_mr`/`rx_mr` stream windows + adaptive spin-then-sleep idle receive in `usb4-llama-rpc`.
- **Wave 5 (Idle Sleep, IPC Bitmasks, Zero-Bounce OFI & Double-Buffered RX)**: Fixed idle spin-reset on `ppoll` timeout and closed `SeqCst` wake races in `usb4-stream-hal` and `Service` (dropping idle emulated CPU from ~89% to < 1%); added `posted_mask` IPC wakeups, 0/1-job tick fast path, `IntoBytes` `WireHeader` + cached `Framer` CRC, precomputed routes + coalesced fabric credits + `poll_fast_batch`, `EAGER_LIMIT = 64 KiB` zero-bounce OFI RMA + 0-byte `RDMA_WRITE_WITH_IMM` credits, and double-buffered `2 × 8 MiB` `rx_mr` in `usb4-llama-rpc`.
- **Wave 6 (CCD Core Pinning, Pipelined RDMA, Eventfd Client Wake & 4-Slot OFI)**: Added L3/CCD physical-core affinity pinning (`--pin-cores`), `16`-frame `writev` TX coalescing, `io_uring` `SINGLE_ISSUER | DEFER_TASKRUN | TASKRUN_FLAG` with `RLIMIT_MEMLOCK`-bounded buffers (`<= 8 MiB` across 4 links), 3-FD `eventfd` client wakeups (`client_wake_fd`) + `poll_blocking_idle`, `MADV_HUGEPAGE` + direct-indexed `fast_mrs` + single-chunk `RdmaWrite` fast path + `PIPE_WINDOWS = 8` + up to 16 concurrent ordered `RdmaWrite` ops per QP (`bench --inflight`), flat route/cost-scale lookup in `Fabric`, aligned `f32` AllReduce summation, default-on 2-deep `usb4-llama-rpc` send pipelining, and 4-deep `4 MiB` OFI bulk pipelining.
- **Wave 7 (Credit-Based `RDMA_WRITE_WITH_IMM` Ring & `BorrowedMr` Bulk Path in `usb4-llama-rpc`)**: Replaced two-sided `RTS`/`GRANT` `SEND`/`RECV` framing in `crates/usb4-llama-rpc` with a 32-slot × 1 MiB credit-based `RDMA_WRITE_WITH_IMM` ring (`U4R3` `rkey` handshake + 4 pre-posted standing receives + piggybacked slot credits), added a zero-copy-TX `BorrowedMr` multi-window fast path (`>= 2 MiB`) for bulk tensor transfers, and fixed `Usb4Socket::receive_impl` in `adapters/llama-rpc/usb4_socket.hpp` to close transactions cleanly across thread handoffs (`negotiate_hello` -> `rpc_dispatcher`). On Dual USB4 at default host `EPP=power` (`boost=0`), `rpc-stream.py` 64 B active RTT improved from `24.16–25.20 µs` (`25.43 µs` Wave 6 `power`) to **`21.33 µs`** (best trial `19.44 µs`, raw `usb4-rdma-ctl bench` at `power`: `9.1 µs` `send_recv` half-RTT, `35.96 / 36.98 / 46.94 Gbit/s` 16 MiB uni-write / uni-read / duplex).

## Measured Dual-Cable Userspace Results (`4` Streams, `--backend usb4-busy-poll --queue-depth 128`)

3-trial medians on healthy dual 40 Gbit/s Gen3x2 hardware (two hosts, `EPP=performance` + CPU boost enabled, and default `EPP=power` + boost disabled; CRC32/integrity verified and per-link skew `<= 1.129×`):

| Layer / Workload | Main Baseline (`perf`) | Peak `perf` (Medians) | Default `power` (Medians) |
| --- | ---: | ---: | ---: |
| **Host RDMA Latency (p50)** | | | |
| 64 B `rdma_write` / `rdma_read` | 12.52 / 10.51 µs | **10.98 / 10.21 µs** | 13.60 / 12.57 µs |
| 64 B / 256 B `rdma_send_recv` | 5.80 / 6.26 µs | **5.88 / 5.67 µs** | 8.03 / 7.48 µs |
| **Host RDMA Bandwidth** | | | |
| 64 KiB `rdma_write_uni` (`--inflight 1` / `8`) | 1.667 GB/s | **1.666 / 2.384 GB/s** | 1.487 / 2.313 GB/s |
| 256 KiB `rdma_duplex` (`--inflight 1` / `8`) | 7.532 GB/s | **7.523 / 10.253 GB/s (82.02 Gb/s)** | 6.672 / 9.186 GB/s |
| 4 MiB `rdma_write_uni` (`--inflight 1` / `8`) | 4.851 GB/s | **5.045 / 5.534 GB/s (44.27 Gb/s)** | 4.793 / 5.345 GB/s |
| 16 MiB `rdma_read_uni` (`--inflight 1` / `8`) | 5.242 GB/s | **5.474 / 5.509 GB/s (44.07 Gb/s)** | 5.281 / 5.288 GB/s |
| 16 MiB `rdma_duplex` (`--inflight 1` / `8`) | 9.430 GB/s | **9.960 / 9.665 GB/s (79.68 Gb/s)** | 7.984 / 8.149 GB/s |
| `f32` SUM AllReduce 1 MiB / 4 MiB | 4.376 / 3.854 GB/s | **4.383 / 4.038 GB/s** | 3.938 / 3.854 GB/s |
| **OFI Tagged (`usb4-ofi-provider`)** | | | |
| 64 B / 4 KiB half-RTT (p50) | 9.26 / 14.66 µs | **7.16 / 12.79 µs** | 9.83 / 15.28 µs |
| 64 KiB half-RTT (p50 / p99) | 60.79 / 1,203.49 µs | **59.16 / 62.74 µs** | 69.69 / 77.84 µs |
| 1 MiB uni / duplex | 2.524 / 2.414 GB/s | **3.290 / 3.543 GB/s** | 2.942 / 3.021 GB/s |
| 16 MiB uni / duplex | 3.392 / 3.246 GB/s | **4.010 / 4.247 GB/s (33.98 Gb/s)** | 3.742 / 3.642 GB/s |
| **Net v12 & `ggml-rpc` (`--backend usb4-busy-poll`)** | | | |
| Net v12 64 B p50 / 16 MiB uni / duplex | 8.64 µs / 4.086 / 5.382 GB/s | **9.53 µs / 3.930 / 4.643 GB/s** | 11.32 µs / 3.593 / 4.127 GB/s |
| `ggml-rpc` 64 B (`rpc`/`pipe`) / 1 MiB / 16 MiB | 20.85 µs / 17.65 / 20.49 Gb/s | **19.09 (20.96) µs / 18.94 / 20.15 Gb/s** | 25.43 µs / 14.70 / 16.07 Gb/s |
| `perf stat` (daemon 16M RDMA: cyc / ins / mig) | 35.58B / 80.58B / 119 | **34.68B / 78.51B / 0** | — |

## Profiling & Measurement Methodology

1. **Microbenchmarks & End-to-End Suites**:
   - `usb4-rdma-ctl bench` (host `rdma_write`, `rdma_read`, `rdma_send_recv`, `rdma_write_uni`, `rdma_read_uni`, `rdma_duplex`, `f32` SUM AllReduce).
   - `benchmarks/mpi-qualify.c` (`--correctness`, `--bench`) and `adapters/ofi/rma-test.c` for Libfabric / Open MPI.
   - Standalone host net v12 (`libusb4_net.so`) and `ggml-rpc` (`libusb4_rpc.so`) latency & bandwidth harnesses.
2. **CPU & Syscall Profiling**:
   - `perf record -F 999 -g` and `perf stat` on `usb4-rdma-ctl serve` during steady-state 64 B latency and 16 MiB duplex transfers, inspecting top hotspots, IPC, cache misses, and context switches.
3. **Correctness & Counter Gates**:
   - Every measurement enforces payload CRC32 or element-wise verification and verifies balanced per-link daemon payload counters via `usb4-rdma-ctl monitor --links`.
