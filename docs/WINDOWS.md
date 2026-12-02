# Experimental Windows USB4 RDMA

The `ndv2` backend uses Microsoft's [USB4 NetworkDirect provider](https://github.com/microsoft/windows-usb4-rdma). It registers aligned send and receive slabs once per link. Local clients use named pipes, shared memory, and events. The RPC library is `usb4_rpc.dll`.

## Setup

On each USB4-capable Windows host, follow the provider guide for the supported Insider build, inter-domain RDMA, test signing, and provider installation. Connect the hosts directly. Set `USB4_ND_PROVIDER_DLL` if the provider is outside the default search path.

Run `usb4-rdma-ctl doctor` to check device discovery. In the cluster configuration, set the link endpoints to `nd://<ipv4>:<port>`. Set the epoch, queue depth, node IDs, and link IDs as in the [two-node example](../examples/two-node.toml).

```powershell
usb4-rdma-ctl serve --config cluster.toml --node 0 --socket .\node0.sock --backend ndv2
```

Use `--backend emulated --emulated-dir <path>` for local tests. Windows unit, named-pipe, shared-memory, and multiprocess emulation tests have run. Physical NetworkDirect link and performance qualification are pending.
