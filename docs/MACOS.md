# Experimental macOS Thunderbolt RDMA

The `tb-rdma` backend uses Apple's Thunderbolt RDMA library. It registers two slabs per link and uses unlinked files for shared memory. The RPC library is `libusb4_rpc.dylib`.

## Setup

Connect two Thunderbolt 5 Macs running macOS 26.2 or later. Enable RDMA with `rdma_ctl enable` in macOS Recovery, then reboot. Assign link-local IPv4 addresses to the Thunderbolt interfaces and check the device names with `ibv_devices`.

Set the link endpoints in the [two-node example](../examples/two-node.toml) to `<rdma_device>@<ipv4>:<port>`. The first endpoint listens on the given address and port for queue-pair setup. Run `usb4-rdma-ctl doctor` to inspect the local devices.

```sh
usb4-rdma-ctl serve --config cluster.toml --node 0 --socket /tmp/u4rd-n0.sock --backend tb-rdma
```

Use `--backend emulated --emulated-dir <path>` for local tests. Physical Thunderbolt link and performance qualification are pending.
