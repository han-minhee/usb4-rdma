# Development

[Quickstart](QUICKSTART.md) · [Architecture](ARCHITECTURE.md) · [Release](RELEASE.md) · [Contributing](../CONTRIBUTING.md)

## Documentation site

Use Python 3.12 in a virtual environment. From the repository root run `python -m pip install -r website/requirements.txt` and `python website/build.py`. Preview with `python -m http.server --directory target/pages`. GitHub Pages deploys the site from `main`.

## Workspace checks

Use the Rust toolchain in `rust-toolchain.toml`, a C11 compiler, Python 3, `pkg-config`, and libfabric 2.7.0+ headers for the OFI provider. `scripts/test-plugins.sh` also uses `cbindgen` 0.29.2 to verify `include/usb4_rpc.h`.

Workspace tests need `io_uring` with registered buffers. They run without USB4 hardware or GPU SDKs. Check the crate you changed first:

```sh
cargo check --locked -p usb4-rdma-core --message-format=short
cargo test --locked -p usb4-rdma-core --quiet
sh scripts/check.sh
```

`sh scripts/check.sh` checks formatting, runs Clippy, and tests the workspace, plugins, and IPC examples. For four-rank OFI emulation, install the [reference MPI stack](MPI.md#build-from-source) and run `make -C adapters/ofi && sh adapters/ofi/test.sh`. For ggml-rpc, use the [llama.cpp fixture](../adapters/llama-rpc/README.md).

## Daemon (`usb4-rdmad`) and transport backends

| Profile | Mechanism | Notes |
| --- | --- | --- |
| `auto` | Automatic best-path selection | Default (`USB4STREAM` -> `Thunderbolt RDMA` -> `USB4-IP`); `200 µs` spin, `200 µs` probe |
| `uring` | Linux `io_uring` (`busy_poll=0`, `throttling=0`) | Per-link pinned workers; `200 µs` spin, `100 µs` probe; `--sqpoll` opt-in |
| `usb4` | Readiness polling (`busy_poll=0`) | Keeps endpoint moderation; `200 µs` spin, `100 µs` probe |
| `usb4-busy-poll` | Kernel busy polling (`busy_poll=1`) | Per-link workers; `500 µs` spin, `50 µs` probe |
| `rdma` (`thunderbolt-rdma`) | Dynamic `librdma.dylib` / `libibverbs` RC QP | Native macOS TB5 RDMA (`rdma_ctl enable`) or Linux `0xFA57` provider with `256 B` inline data probe |
| `usb4-ip` (`tcp`) | Direct zero-copy `DirectRings` TCP worker (paired bulk + express control sockets) over `thunderbolt-net` / Thunderbolt Bridge | Cross-OS Linux ↔ macOS & fallback; `2` parallel lanes default (`--streams`), `--usb4-ip-express true`, `200 µs` spin, `200 µs` probe |
| `emulated` / `emulated-uring` | Unix socket reactor | Software testing (`--emulated-dir` implies `emulated`) |

Native operation requires `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, and `CONFIG_CONFIGFS_FS` (`usb4-rdma-ctl doctor`).

- **Optional config & defaults**: `usb4-rdma-ctl init` auto-detects `--service` when one supported stream service exists (`--all` provisions/resets/tears down all discovered supported services; `--reset` tears down before applying to reset USB4 hop credits; `--teardown` removes an endpoint; `couple` manages Linux 7.5+ ConfigFS hardware-hop coupling); `usb4-rdmad` defaults to node `0`, `--epoch 1`, `--checksum header` (`full` enables payload CRC32), `--routing ecmp` (`wcmp` and `max-bandwidth` supported), and auto-discovers ConfigFS endpoints when `-c/--config` is omitted, or converges multi-node fabrics via repeated `--peer <id>=<spec>` (`--expect-nodes <N>`, `U4LS`/`U4LC`/`U4LA`). URI specs accept `?iface=<dev>` and `?role=listen|connect`. `cluster.toml` supports optional `routing`, `speed_a_to_b_mbps`, `speed_b_to_a_mbps`, `streams` (`1..=8`), and `express` fields while keeping legacy digests unchanged. `usb4-rdmad`, `monitor`, `bench`, and `Context::open_default()` resolve the IPC socket via `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`.
- **USB4-IP multi-lane, express socket, & macOS runtime**: Zero-config `auto`/`usb4-ip` negotiates `--streams <1..=8>` (`USB4_RDMA_STREAMS`, default `2`, `U4LN` sub-lanes) and `CAP_USB4_IP_EXPRESS` (`--usb4-ip-express`, `USB4_RDMA_USB4_IP_EXPRESS`, default `true`) before cluster synthesis; node `0` listens on TCP and UDP beacons simultaneously so direct `--peer` connections succeed without a beacon. When both peers enable express mode, each lane pairs a bulk TCP socket (`4 MiB` stepped buffers, `TCP_NOTSENT_LOWAT=256 KiB` via `USB4_RDMA_TCP_NOTSENT_LOWAT`) with a dedicated express control TCP socket (`lane_idx | 0x80`, `512 KiB` stepped buffers, no `TCP_NOTSENT_LOWAT` cap) and an independent `ctrl_rx_slots` ring (`CTRL_RING_CAP = 32`) serviced on the same single worker thread (`dual_tcp_worker_loop`) so `Credit`/`Ack`/`Grant`/`Rts+FLAG_EAGER` frames bypass bulk queues in both directions with zero extra threads. Direct zero-copy `DirectRings` TCP sockets (`sendmsg(..., MSG_NOSIGNAL | MSG_DONTWAIT)` on Linux, `SO_NOSIGPIPE` on macOS, `TCP_QUICKACK` via `USB4_RDMA_TCP_QUICKACK`, optional `USB4_RDMA_TCP_BUSY_POLL_US`) are default because live Linux ↔ macOS profiling beat `io_uring` TCP by +20–34% duplex. Opt into Linux `io_uring` for TCP with `--usb4-ip-uring true` (disables paired express sockets). On macOS, `wait_fds` uses a thread-local `kqueue`, shared arenas use `shm_open` + immediate `shm_unlink` (accepting Darwin's 16 KiB page rounding), and `usb4-rdma-ctl doctor` emits `usb4_ip_tuning` warnings (MTU, `delayed_ack`, `socket` buffers, `rdma_ctl status`).
- **Affinity, power, & OOB bootstrap**: `usb4-rdmad --pin-cores <bool>` pins `Service` and per-link workers to primary L3/CCD physical cores on Linux or promotes `QOS_CLASS_USER_INTERACTIVE` (P-cores) on macOS (default `true` for all hardware and network backends). `usb4-busy-poll` also requests `/dev/cpu_dma_latency = 0` (`--cpu-dma-latency-us`, opt-out via `--allow-cstates`) to suppress C-state exit spikes; `usb4-rdma-ctl doctor` audits ASPM, IOMMU, USB4 `power/control`, DRM UMA VRAM/GTT settings, `/dev/net/tun` availability, and `RLIMIT_MEMLOCK`. Pass `--oob-iface usb4-oob0` (`--oob-subnet`, `--oob-mtu`, or `--oob-no-configure` to skip netlink IP/MTU/UP setup) to multiplex OOB TCP/UDP bootstrap traffic over `Kind::OobPacket` without physical Ethernet NICs, and inspect live checksum/OOB/routing telemetry via `usb4-rdma-ctl monitor --links`. Idle workers sleep in `ppoll`/`kqueue` after `--spin-us` elapses (up to `1_000_000` µs); blocking CQ waits use `eventfd` or non-blocking pipes (`client_wake_fd`).
- **Size flags**: `--max-mr-bytes`, `--mr-bytes`, `--bytes`, `--bw-total-bytes`, `--lat-sizes`, and `--bw-sizes` accept `K`/`M`/`G` binary suffixes (`64K`, `4M`, `2G`).
- **Faults & coordinated stops**: On link error or timeout, `usb4-rdmad` logs node/epoch/port/link ID and exits nonzero. Internal test harnesses can pass `--shutdown-fd <fd>` (`--shutdown-timeout-ms`, default `5000`) for coordinated `PREPARE`/`PREPARED`/`RELEASE` teardown.
