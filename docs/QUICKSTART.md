# Quickstart

[Docs](https://han-minhee.github.io/usb4-rdma/) · [Architecture](ARCHITECTURE.md) · [Rust SDK](../crates/README.md) · [dubu-stack USB4 guide](https://han-minhee.github.io/dubu-stack/docs/usb4/)

[Install the tools](#1-install) first. On one machine, continue with [local emulation](#local-emulation). On two Linux hosts with USB4STREAM, follow steps 2 and 3. For macOS or USB4-IP, skip to [step 3](#3-start-and-verify).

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

In a second terminal on each host, check the link.

```sh
usb4-rdma-ctl monitor --links
```

The default `--backend auto` chooses USB4STREAM on Linux with ConfigFS endpoints, Thunderbolt RDMA on enabled Apple silicon Macs or compatible `0xFA57` providers, or USB4-IP for mixed platforms and non-TB5 links.

<details markdown="1">
<summary>Socket paths and network discovery</summary>

The daemon uses `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`.

In network mode, node 0 listens for TCP connections and UDP discovery on port `19400` by default. Use `--listen-port` to change it. Use `--streams` to select 1–8 TCP lanes (default 2). Each lane has an express control socket on the same worker thread by default (`--usb4-ip-express true`).

To skip UDP discovery, pass `--peer <ip>`, `-e auto://<host>:<port>`, `-e rdma://...`, or `-e usb4-ip://...`. If Linux blocks inbound TCP on `thunderbolt0`, run node 0 on macOS and connect from Linux with `--peer`.

</details>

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

- **Custom cluster config**: Pass `-c <file.toml>` for 3+ node chains (up to 256 nodes / 255 host-relayed hops), rings, stars, trees, grids, tori, skip-chains, or meshes (see [examples/two-node.toml](../examples/two-node.toml), [examples/chain.toml](../examples/chain.toml), and [examples/ring.toml](../examples/ring.toml)). Generate and inspect topologies with `usb4-rdma-ctl topology generate <chain|ring|mesh|star|tree|grid|torus|skip-chain> --nodes <N>` (plus `--hop-speeds`, `--asymmetric-speed`, `--routing`, `--streams`, `--transport`) and `usb4-rdma-ctl topology inspect <file.toml>`.
- **Zero-config multi-node**: Pass repeatable `--peer <peer_id>=<spec>` (e.g. `usb4-rdmad -n 1 --peer 0=usb4-ip://169.254.1.1:19400 --peer 2=rdma://169.254.2.2:19401?iface=en5`) to auto-converge topology and directional link speeds without writing a `cluster.toml`.
- **Containers**: Grant ConfigFS read access, `/dev/tbstream*` read/write access, and access to the daemon socket under the same UID (`SO_PEERCRED`). For `--backend uring`, allow `io_uring_*` syscalls and `RLIMIT_MEMLOCK >= 8 MiB`.

## Troubleshooting

- **No service in `doctor` / `init`**: Verify `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, `CONFIG_CONFIGFS_FS`, and cable negotiation.
- **Linux ↔ macOS USB4-IP tuning**: Run `usb4-rdma-ctl doctor` to inspect `usb4_ip_tuning` warnings (MTU `1500` vs jumbo frames, macOS `delayed_ack`, socket buffer limits, and `rdma_ctl status`). Keep `--streams 2` on 4 P-core Macs (e.g. M4 Air) so worker + reactor threads leave a P-core for kernel TCP and the app.
- **macOS background sessions**: On macOS 27.x, processes detached past a closed SSH session (`nohup ... &`) lose LAN socket delivery; run `usb4-rdmad` in an active terminal session or via `launchd`.
- **Fabric stays unready**: Check matching `--epoch`, crossed hop IDs, same endpoint count on both hosts, and `/dev/tbstream*` permissions.
- **After a link drop**: Increment `--epoch` (or `epoch` in TOML) across nodes and restart cleanly (`SIGTERM`).
