# Quickstart

[Docs](https://han-minhee.github.io/usb4-rdma/) · [Architecture](ARCHITECTURE.md) · [Rust SDK](../crates/README.md) · [dubu-stack USB4 guide](https://han-minhee.github.io/dubu-stack/docs/usb4/)

!!! tip "Choose your path"
    - **No cables yet?** Skip directly to [local emulation](#local-emulation) to run two daemons and the Rust SDK example on one machine.
    - **Two hosts with USB4 cables?** Follow steps 1–3 below.

## 1. Install

Install the daemon and CLI from [crates.io](https://crates.io/crates/usb4-rdma-ctl/0.1.3) with Rust 1.100 or later and a C toolchain.

```sh
cargo install usb4-rdma-ctl --version 0.1.3 --locked
```

For physical links, install on both hosts. You can also use the [x86-64 Linux bundle](RELEASE.md#install-the-linux-bundle) or build from the release tag.

```sh
git clone --branch v0.1.3 --depth 1 https://github.com/han-minhee/usb4-rdma.git
cd usb4-rdma
cargo build --locked --release -p usb4-rdma-ctl
export PATH="$PWD/target/release:$PATH"
```

To try the SDK on one host without cables, skip to [local emulation](#local-emulation).

## 2. Provision USB4STREAM

Check for kernel USB4STREAM and ConfigFS support. The default backend also needs io_uring with registered buffers. Connect the cables. Host A detects a single local service and prints the peer command:

```sh
sudo "$(command -v usb4-rdma-ctl)" init --apply
```

On host B, run the printed command with the hop IDs swapped:

```sh
sudo "$(command -v usb4-rdma-ctl)" init --in-hopid <A_OUT> --out-hopid <A_IN> --apply
```

Run `usb4-rdma-ctl doctor` to verify `/dev/tbstream*` permissions, `host_tuning` warnings (ASPM, `thunderbolt_net`, C-state latency, UMA VRAM/GTT), and `usb4_v2_80g` link negotiation. Pass `init --reset` (or `init --teardown --apply`) between jobs to reset USB4 hop credit counters, or `couple` on Linux 7.5+ for hardware-hop coupling. For multi-cable bonds, pass distinct `--name` values (e.g. `--name u4rd0`, `--name u4rd1`) and `--service` if multiple links exist.

## 3. Start and verify

Start the daemon on each host without a config file:

```sh
# Host A (node 0)
usb4-rdmad

# Host B (node 1)
usb4-rdmad -n 1
```

Both daemons bind `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`, and `--backend auto` (default) picks the fastest available transport (`USB4STREAM` on Linux when ConfigFS endpoints exist, `Thunderbolt RDMA` between enabled Apple Silicon Macs or compatible `0xFA57` providers, or `USB4-IP` across Linux ↔ macOS and non-TB5 links). In zero-config network mode, node `0` accepts both direct TCP connections and UDP discovery beacons on `--listen-port` (default `19400`), negotiates `--streams <1..=8>` parallel TCP lanes (default `2`), and pairs each lane with a dedicated express control socket (`--usb4-ip-express true`, default) on the same worker thread to keep control frames ahead of bulk queues. Pass `--peer <ip>` (or `-e auto://<host>:<port>`, `-e rdma://...`, `-e usb4-ip://...`) when bypassing UDP beacon discovery; if Linux firewall rules block unsolicited inbound TCP on `thunderbolt0`, run the macOS host as node `0` and connect from Linux with `--peer`. Verify readiness:

```sh
usb4-rdma-ctl monitor --links
```

## Local emulation

Open three terminals in the same directory on one host. Make sure `usb4-rdmad` and `usb4-rdma-ctl` are on your `PATH` in each terminal. Keep both daemons running.

**Terminal 1 — node 0**

```sh
mkdir -m 700 -p demo-run
usb4-rdmad --emulated-dir "$PWD/demo-run/links" -s "$PWD/demo-run/n0.sock"
```

**Terminal 2 — node 1**

```sh
usb4-rdmad -n 1 --emulated-dir "$PWD/demo-run/links" -s "$PWD/demo-run/n1.sock"
```

**Terminal 3 — Rust client**

```sh
export USB4_RDMA_SOCKET="$PWD/demo-run/n0.sock"
peer_socket="$PWD/demo-run/n1.sock"
usb4-rdma-ctl monitor --links
```

Wait for `fabric: ready` (or pass `--json` for `"fabric_ready":true`), then run the [SDK example](../crates/usb4-rdma/examples/round_trip.rs) in a new project using the published crate.

```sh
cargo new --vcs none usb4-demo
cd usb4-demo
curl -fsSLo src/main.rs https://raw.githubusercontent.com/han-minhee/usb4-rdma/v0.1.3/crates/usb4-rdma/examples/round_trip.rs
cargo add usb4-rdma@=0.1.3
cargo run --locked -- "$peer_socket"
```

From a source checkout, run the example directly after setting `USB4_RDMA_SOCKET` and `peer_socket` as above.

```sh
cargo run --locked -p usb4-rdma --example round_trip -- "$peer_socket"
```

The client clears its local buffer before reading back the peer’s bytes. On success it prints `Verified one-sided write and read: hello over USB4`. Stop the daemons with Ctrl+C.

## Custom topologies and containers

- **Custom cluster config**: Pass `-c <file.toml>` for 3+ node chains, rings, or meshes (see [examples/two-node.toml](../examples/two-node.toml), [examples/chain.toml](../examples/chain.toml), and [examples/ring.toml](../examples/ring.toml)). Generate and inspect topologies with `usb4-rdma-ctl topology generate <chain|ring|mesh> --nodes <N>` and `usb4-rdma-ctl topology inspect <file.toml>`.
- **Containers**: Grant ConfigFS read access, `/dev/tbstream*` read/write access, and access to the daemon socket under the same UID (`SO_PEERCRED`). For `--backend uring`, allow `io_uring_*` syscalls and `RLIMIT_MEMLOCK >= 8 MiB`.

## Troubleshooting

- **No service in `doctor` / `init`**: Verify `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, `CONFIG_CONFIGFS_FS`, and cable negotiation.
- **Linux ↔ macOS USB4-IP tuning**: Run `usb4-rdma-ctl doctor` to inspect `usb4_ip_tuning` warnings (MTU `1500` vs jumbo frames, macOS `delayed_ack`, socket buffer limits, and `rdma_ctl status`). Keep `--streams 2` on 4 P-core Macs (e.g. M4 Air) so worker + reactor threads leave a P-core for kernel TCP and the app.
- **macOS background sessions**: On macOS 27.x, processes detached past a closed SSH session (`nohup ... &`) lose LAN socket delivery; run `usb4-rdmad` in an active terminal session or via `launchd`.
- **Fabric stays unready**: Check matching `--epoch`, crossed hop IDs, same endpoint count on both hosts, and `/dev/tbstream*` permissions.
- **After a link drop**: Increment `--epoch` (or `epoch` in TOML) across nodes and restart cleanly (`SIGTERM`).
