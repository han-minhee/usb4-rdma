# usb4-rdma

Use the installed shared rules from agent-rules. Run `agent-workflow start`
for applicable guidance and `agent-workflow check` for repository checks.

Read `README.md`, `docs/DEVELOPMENT.md`, `docs/PROTOCOL.md`, and `docs/MEMORY.md` before changing code.
Follow `docs/RELEASE.md` for crates.io publication and Linux bundle verification.

- Target Linux across the workspace, examples, and verification.
- Expose the Rust client API through `crates/usb4-rdma` using explicit re-exports. Implementation crates keep their own interfaces. Keep the facade doctest, `crates/README.md`, and `llms.txt` current.
- Keep protocol, memory-ownership, and RPC C header (`include/usb4_rpc.h`) documentation consistent with the implementation.
- Keep steady-state data paths bounded with zero per-packet heap allocation.
- Document every `unsafe` block's lifetime and synchronization invariants (`unsafe_op_in_unsafe_fn` and `clippy::undocumented_unsafe_blocks` are denied workspace-wide).
- Keep the repository vendor-neutral and public-safe: do not add hardware-vendor lock-in to core crates or commit private hostnames, IPs, credentials, or internal deployment logs.
- Keep emulated multiprocess IPC tests, Linux `io_uring` checks, and physical Linux `USB4STREAM` hardware acceptance distinct in validation reports.
