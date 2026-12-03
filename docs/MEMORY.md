# Memory and completion ownership

`usb4-rdma-ctl` runs in a separate process without `CAP_SYS_PTRACE` and supports two memory registration models:

- **Shared MRs (`alloc_mr` / `reg_mr_fd`)**: Page-aligned sealed `memfd` passed via `SCM_RIGHTS`. Handles one-sided `RDMA_WRITE` and `RDMA_READ` inside the daemon without target app involvement and skips app-to-IPC copies (`MAX_CLIENT_MRS = 64`, default `--max-mr-bytes = 2 GiB`).
- **Borrowed Local MRs (`reg_mr_local`)**: Borrows caller buffers (`LOCAL_READ | LOCAL_WRITE` only; remote access rejected) and stages payloads through a bounded 64-slot (`1 MiB`/slot) shared-memory IPC arena.

## Safety and dataflow contracts

- **Lifetime & ordering**: Callers must keep local buffers live until completion and synchronize concurrent reads/writes against in-flight one-sided `RDMA_WRITE` ranges (`RDMA_WRITE_WITH_IMM`, ordered `SEND`, or barrier).
- **Safe Rust access & deregistration**: Shared-memory wrappers perform bounds-checked copies without aliasing `&mut [u8]` references. `CTRL_DEREG_MR` revokes `rkey` immediately and defers `munmap` until active transfers finish.
- **IPC ownership**: Arena slots transition `FREE -> POSTED -> BUSY -> READY -> CONSUMED -> COMPLETE/FAILED` using release/acquire atomics, backed by a paired `eventfd` (`wake_efd`) passed over `SCM_RIGHTS` so an idle sleeping daemon wakes immediately on submission.
- **Two-sided eager & pipelining**: Messages `<= 16 KiB` travel inline on `Rts (FLAG_EAGER)` into reusable daemon buffers or directly into `FLAG_IPC_INLINE_READY` slots / registered destination MRs in 1 RTT. Registered multi-window host/MR transfers (`> 1 MiB`) pipeline up to 4 concurrent `1 MiB` `Grant`/`Data` windows.
- **HAL zero-copy ring**: The threaded stream worker (`ThreadedLink::spawn_stream`) writes directly from `DirectTxSlot` via `write`/`writev` without an intermediate copy, and parses inbound frames directly out of an 8 × 526 KiB slab ring refcounted per slab until consumed by `Service`.
- **Adapter staging**:
  - `usb4-ofi-provider` (`tagged/`) maintains pre-registered TX/RX RDMA ring slots (`64 × 64 KiB` small slots + `2 × 8 MiB` bulk slots), direct-matches arriving `Kind::Eager` frames into pre-posted user buffers, and encodes/reads bulk RMA directly against the `Usb` TX/RX MRs.
  - `usb4-nccl-net` retains the `1 MiB` IPC arena for small/inline (`<= 1 MiB`) host buffers and lazily registers paired `2 × 16 MiB` TX/RX `SharedRegion` staging pools (`StagePool`) for `1 MiB < len <= 16 MiB` host transfers, while `usb4-gpu-staging` uses 8 TX/RX pinned host staging slots (`STAGING_SLOTS = 8`) with thread-local device caching.
  - `usb4-llama-rpc` allocates `8 MiB` send windows (one by default, or two with `USB4_RPC_PIPELINE_SEND=1`) and a double-buffered `2 × 8 MiB` receive MR so the next `8 MiB` receive can be posted before copying out of the current window. A window is reused only after completion, and flush waits for all pending sends. Messages `<= 16 KiB` use the 1-RTT `FLAG_EAGER` path.
  - Upstream Linux `USB4STREAM` currently stages through kernel DMA pages; direct GPU zero-copy (`DeviceAttr::zero_copy_dma`) remains on the [roadmap](ROADMAP.md).
