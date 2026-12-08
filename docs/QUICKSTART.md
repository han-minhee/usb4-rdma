# Quickstart

## 1. Install

With Rust 1.100.0 and a C toolchain, build the daemon and CLI from the release tag:

```sh
git clone --branch v0.1.0 --depth 1 https://github.com/han-minhee/usb4-rdma.git
cd usb4-rdma
cargo build --locked --release -p usb4-rdma-ctl
export PATH="$PWD/target/release:$PATH"
```

For physical USB4, repeat on both hosts. After publication you can also install with `cargo install usb4-rdma-ctl --version '=0.1.0' --locked` or unpack the [x86-64 Linux bundle](RELEASE.md#install-the-linux-bundle).

To try the SDK on one Linux machine, skip to [local emulation](#local-emulation).

## 2. Provision USB4STREAM

Connect the USB4 cable(s). On Host A, provision an endpoint (auto-detects the local service when one exists and prints the peer command):

```sh
sudo "$(command -v usb4-rdma-ctl)" init --apply
```

Run the printed peer command on Host B with the swapped hop IDs:

```sh
sudo "$(command -v usb4-rdma-ctl)" init --in-hopid <A_OUT> --out-hopid <A_IN> --apply
```

Run `usb4-rdma-ctl doctor` to verify `/dev/tbstream*` permissions for the user running the daemon. For multi-cable bonds, pass distinct `--name` values (e.g. `--name u4rd0`, `--name u4rd1`) and `--service` if multiple links exist.

## 3. Start and verify

Start the daemon on each host without a config file:

```sh
# Host A (node 0)
usb4-rdmad

# Host B (node 1)
usb4-rdmad -n 1
```

Both daemons bind `$USB4_RDMA_SOCKET`, `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`, and auto-discover local ConfigFS endpoints (override with `-e/--endpoint`, `-s/--socket`, or `--epoch`). Verify readiness:

```sh
usb4-rdma-ctl monitor --links
```

## Local emulation

Open three terminals in the checkout on one Linux machine. In each terminal run `export PATH="$PWD/target/release:$PATH"`. Leave the two daemons running while using the client.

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

Wait for `"fabric_ready":true`, then run the [SDK example](../crates/usb4-rdma/examples/round_trip.rs) from the checkout:

```sh
cargo run --locked -p usb4-rdma --example round_trip -- "$peer_socket"
```

After crates.io publication, you can also run it from a fresh application:

```sh
cargo new --vcs none usb4-demo
cp crates/usb4-rdma/examples/round_trip.rs usb4-demo/src/main.rs
cd usb4-demo
cargo add usb4-rdma@=0.1.0
cargo run --locked -- "$peer_socket"
```

Expected output: `Verified one-sided write and read: hello over USB4`. The example waits for the write to complete, clears the local buffer, reads the peer's bytes back, and checks their contents. Stop both daemons with Ctrl+C when finished.

## Custom topologies and containers

- **Custom cluster config**: Pass `-c <file.toml>` for 3+ node meshes/rings or explicit link tuning (see [examples/two-node.toml](../examples/two-node.toml) and [examples/dual-link.toml](../examples/dual-link.toml)).
- **Containers**: Grant ConfigFS read access, `/dev/tbstream*` read/write access, and access to the daemon socket under the same UID (`SO_PEERCRED`). For `--backend uring`, allow `io_uring_*` syscalls and `RLIMIT_MEMLOCK >= 8 MiB`.

## Troubleshooting

- **No service in `doctor` / `init`**: Verify `CONFIG_USB4_STREAM`, `CONFIG_USB4_CONFIGFS`, `CONFIG_CONFIGFS_FS`, and cable negotiation.
- **Fabric stays unready**: Check matching `--epoch`, crossed hop IDs, same endpoint count on both hosts, and `/dev/tbstream*` permissions.
- **After a link drop**: Increment `--epoch` (or `epoch` in TOML) across nodes and restart cleanly (`SIGTERM`).
