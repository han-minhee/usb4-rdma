# Memory and completion ownership

`usb4-rdma-ctl` runs in a separate process without `CAP_SYS_PTRACE` and supports two memory registration models:

- **Shared MRs (`alloc_mr` / `reg_mr_fd`)**: Page-aligned sealed `memfd` passed via `SCM_RIGHTS`. Handles one-sided `RDMA_WRITE` and `RDMA_READ` inside the daemon without target app involvement and skips app-to-IPC copies (`MAX_CLIENT_MRS = 64`, default `--max-mr-bytes = 2 GiB`).
- **Borrowed Local MRs (`reg_mr_local`)**: Borrows caller buffers (`LOCAL_READ | LOCAL_WRITE` only; remote access rejected) and stages payloads through a bounded 64-slot (`1 MiB`/slot) shared-memory IPC arena.

## Safety and dataflow contracts

- **Lifetime & ordering**: Callers must keep local buffers live until completion and synchronize concurrent reads/writes against in-flight one-sided `RDMA_WRITE` ranges (`RDMA_WRITE_WITH_IMM`, ordered `SEND`, or barrier).
- **Safe Rust access & deregistration**: Shared-memory wrappers perform bounds-checked copies without aliasing `&mut [u8]` references. `CTRL_DEREG_MR` revokes `rkey` immediately and defers `munmap` until active transfers finish.
- **IPC ownership**: Arena slots transition `FREE -> POSTED -> BUSY -> READY -> CONSUMED -> COMPLETE/FAILED` using release/acquire atomics (backed by advisory `MADV_HUGEPAGE`), plus a 3-FD `SCM_RIGHTS` exchange carrying paired wake `eventfd`s (`wake_fd` for daemon wakeup and `client_wake_fd` for blocking completion waits via `poll_blocking_idle` without sleep polling).
- **Two-sided eager & pipelining**: Messages `<= 16 KiB` travel inline on `Rts (FLAG_EAGER)` directly into `FLAG_IPC_INLINE_READY` slots, reusable daemon buffers, or directly into registered destination MRs in 1 RTT. Registered multi-window host/MR transfers (`> 1 MiB`) pipeline up to 8 concurrent `1 MiB` `Grant`/`Data` windows (`PIPE_WINDOWS = 8`), and plain `RDMA_WRITE` ops (without immediate) pipeline up to 16 ops concurrently per QP behind any barrier.
- **HAL zero-copy ring**: The threaded stream worker (`ThreadedLink::spawn_stream_pinned`) writes directly from `DirectTxSlot` via `write`/`writev` (coalescing up to 16 queued slots per syscall) without an intermediate copy, and parses inbound frames directly out of an `8 × 526 KiB` (`16 × MAX_FRAME`) slab ring refcounted per slab until consumed by `Service`. `UringLink` uses `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_TASKRUN_FLAG` (with fallback) and `TX_CAP = 32` / `RX = 16 × MAX_FRAME` registered buffers (~`6.3 MiB` across 4 links, fitting within default `8 MiB` `RLIMIT_MEMLOCK`).
- **Adapter staging**:
  - `usb4-ofi-provider` (`tagged/`) maintains pre-registered TX/RX RDMA ring slots (`64 × 64 KiB` small slots + `4 × 4 MiB` bulk slots, ~`16.8 MiB` TX / ~`21 MiB` RX per peer), direct-matches arriving `Kind::Eager` frames into pre-posted user buffers, and encodes/reads bulk RMA directly against the `Usb` TX/RX MRs.
  - `usb4-nccl-net` retains the `1 MiB` IPC arena for small/inline (`<= 1 MiB`) host buffers and lazily registers paired `2 × 16 MiB` TX/RX `SharedRegion` staging pools (`StagePool`) for `1 MiB < len <= 16 MiB` host transfers, while `usb4-gpu-staging` uses 8 TX/RX pinned host staging slots (`STAGING_SLOTS = 8`) with thread-local device caching.
  - `usb4-llama-rpc` allocates `2 × 8 MiB` send windows (2-deep pipelined by default; set `USB4_RPC_PIPELINE_SEND=0` to disable) and a double-buffered `2 × 8 MiB` receive MR so the next `8 MiB` receive can be posted before copying out of the current window, sleeping on `poll_blocking_idle` when idle. Messages `<= 16 KiB` use the 1-RTT `FLAG_EAGER` path.
  - Upstream Linux `USB4STREAM` currently stages through kernel DMA pages; direct GPU zero-copy (`DeviceAttr::zero_copy_dma`) remains on the [roadmap](ROADMAP.md).
