# usb4-rdma

Use [llms.txt](llms.txt) to find the owning component
and read the guides relevant to the change. Use [Workspace checks](docs/DEVELOPMENT.md)
for iteration, the [documentation build](docs/DEVELOPMENT.md#documentation-site) for Pages changes, and [the release guide](docs/RELEASE.md) for packaging.

- Keep the SDK's explicit re-exports, doctest, [round-trip example](crates/usb4-rdma/examples/round_trip.rs), and [crate guide](crates/README.md) aligned.
- Check [wire](docs/PROTOCOL.md), [memory](docs/MEMORY.md), and [C ABI](include/usb4_rpc.h) contracts when changing them.
- Keep steady-state work bounded, with no per-packet heap allocation. Explain lifetime and synchronization invariants at every `unsafe` block.
- Keep vendor dependencies in adapters and private identifiers, credentials, and logs out of Git.
- Report emulation, Linux `io_uring`, and physical USB4STREAM checks separately.
