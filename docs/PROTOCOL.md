# Wire protocol (`U4RD` v2)

Frames use little-endian fields, a **104-byte header**, and `0..=32768` bytes of payload (`CHUNK = 32 KiB`, `MAX_FRAME = 32872`), protected end-to-end by CRC32 over header + payload.

## Header layout

| Offset | Size | Field | Purpose |
| --- | --- | --- | --- |
| `0` | 4 | `magic` | ASCII `U4RD` |
| `4` | 2 | `version` | `2` |
| `6` | 2 | `kind` | Frame type (`1..=17`) |
| `8` | 4 | `length` | Payload bytes (`0..=32768`) |
| `12` | 4 | `flags` | Bits `26..=31`: routing (`FLAG_DIRECT` bit 31, `FLAG_PATH_MASK` bits 29..=30, `FLAG_VC_MASK` bits 26..=28; or `Credit` VC `0..=4`); Bit 0: `FLAG_WITH_IMM`; Bit 1: `FLAG_EAGER` (`Rts` inline `<= 16 KiB`) |
| `16` / `20` | 4 / 4 | `source` / `destination` | Source and destination `NodeId` |
| `24` | 4 | `hops` | Remaining hop limit (`1..=64`) |
| `28` / `100` | 4 / 4 | `tag_low` / `tag_high` | 64-bit tag or immediate value |
| `32` | 8 | `epoch` | Immutable cluster session epoch (`> 0`) |
| `40` | 8 | `connection` | Bidirectional QP ID (`initiator << 32 \| counter`) |
| `48` | 8 | `request` | Request ID or link incarnation nonce |
| `56` / `64` | 8 / 8 | `offset` / `total` | Byte offset and total length of transfer window |
| `72` / `80` | 8 / 8 | `rkey` / `remote_offset` | Remote MR capability key and byte offset (or `Rts` sequence) |
| `88` | 8 | `aux` | Grant/ACK size, echoed nonce, listener ID, `WITH_IMM` total, or status |
| `96` | 4 | `crc32` | CRC32 checksum (header bytes `96..100` zeroed) |

## Flow and liveness

- **Control vs. data frames**: `Data (6)`, `RdmaWrite (14)`, and `RdmaReadResp (17)` consume per-hop, per-virtual-channel (`0..=4`) receive credits and stripe (`> 32 KiB`) round-robin across equal-cost paths (`FLAG_PATH_MASK`, up to 4 paths) and host controllers. Link/QP control frames (`Hello`, `HelloAck`, `Ping`, `Pong`, `Credit`, `Open`, `OpenAck`, `Close`, `Error`, `Rts` including `FLAG_EAGER <= 16 KiB`, `Grant`, `Ack`, `RdmaWriteAck`, `RdmaReadReq`) use reserved control queues so small two-sided traffic does not head-of-line block behind bulk one-sided transfers.
- **Multi-hop routing & cut-through forwarding**: Cluster topologies compute bandwidth-aware, load-balanced shortest paths with LASH layered virtual channels (`1..=4`, with an acyclic Up*/Down* escape layer) and verify an acyclic channel dependency graph per VC (`Routes::verify_acyclic`). Intermediate nodes forward transit frames directly from the ingress stream buffer into the egress TX ring (cut-through) when direct submission is ready, falling back to per-VC queues without cross-neighbor head-of-line blocking.
- **Two-sided `SEND`/`RECV`**: Messages `<= 16 KiB` travel inline on `Rts (FLAG_EAGER)` directly in 1 RTT (`Rts+FLAG_EAGER` -> `Ack`), strictly preserving per-QP FIFO matching order alongside larger `Rts`/`Grant`/`Data`/`Ack` transfers (with up to `8 x 1 MiB` pipelined windows for registered multi-window MRs).
- **One-sided RDMA**: `RDMA_WRITE` / `RDMA_READ` stream bounded `<= 1 MiB` windows directly against daemon-validated `(connection, rkey, access, bounds)` without `Rts`/`Grant` round trips (up to 8 concurrent windows per op); invalid access returns `STATUS_REMOTE_ACCESS_ERR` for that work request alone.
- **Ordered writes**: The target acknowledges each write window after validation and copying. Up to 16 plain `RDMA_WRITE` ops (without immediate) can pipeline concurrently on a QP when no `SEND` or `RDMA_WRITE_WITH_IMM` barrier is ahead of them; a barrier holds subsequent ordered work on that QP until preceding ops complete. A failed write completes queued dependent work with an error. Windows already copied may remain visible.
- **Fail-stop epochs**: Links exchange 64-bit incarnation nonces + SHA-256 topology digests (`Hello`/`HelloAck`) and monitor health via `Ping`/`Pong`. Any epoch/digest mismatch or link loss ends the epoch cleanly.

## OFI / Libfabric tagged framing (`U4F4`)

Over established `QueuePair` connections (`Transport::Usb`), `usb4-ofi-provider` layers a lightweight `32`-byte `U4F4` header over pre-registered `64 × 64 KiB` small slots and `4 × 4 MiB` bulk slots via `RDMA_WRITE_WITH_IMM` credit signaling:

- **`Eager <= 64 KiB` & ack piggybacking**: Small messages inline into small slots and direct-match pre-posted receives; in-order eager completions piggyback cumulative `ack_eager` counts in header byte `28` (and bits `16..23` of `CREDIT_IMM_FLAG` immediates), eliminating separate `Done` round trips, while standalone `Credit` signaling uses 0-byte `RDMA_WRITE_WITH_IMM`.
- **Bulk RMA**: Large `RmaWrite` / `RmaResult` transfers (`> 64 KiB`, up to `4 MiB` per chunk, 4-deep in-flight TX ring) share the `4 × 4 MiB` bulk slot ring directly into/out of registered `Usb` TX/RX MRs without intermediate scratch copies.
