# Release

[Quickstart](QUICKSTART.md) · [Development](DEVELOPMENT.md) · [Changelog](../CHANGELOG.md) · [Security](../SECURITY.md)

Version `0.1.3` keeps wire protocol and daemon IPC version `2` ([crate list](../crates/README.md)), adds zero-copy MR TX, express control rings, `io_uring` wakeups, FIFO pipelined sends in `usb4-rdma-core`, pipelined RPC/NCCL rings with tuned `uring` defaults, and cross-platform packaging hygiene (see [CHANGELOG.md](../CHANGELOG.md)).

## Install the Linux bundle

Download `usb4-rdma-linux-x86_64.tar.gz` and its `.sha256` from the [v0.1.3 GitHub release](https://github.com/han-minhee/usb4-rdma/releases/tag/v0.1.3). The bundle needs glibc 2.34+. Physical links also need the kernel options in the [quickstart](QUICKSTART.md#2-provision-usb4stream).

```sh
sha256sum -c usb4-rdma-linux-x86_64.tar.gz.sha256
tar -xzf usb4-rdma-linux-x86_64.tar.gz
(cd usb4-rdma-linux-x86_64 && sha256sum -c SHA256SUMS)
export PATH="$PWD/usb4-rdma-linux-x86_64/bin:$PATH"
usb4-rdmad --version
usb4-rdma-ctl --version
```

The bundle also ships the [Open MPI provider](MPI.md#use-the-release-provider) (requires libfabric 2.7.0+), NCCL/RCCL plugins (require CUDA/ROCm for GPU buffers), `libusb4_rpc.so`, `include/usb4_rpc.h`, and launchers for vLLM, SGLang, and `llama.cpp`.

## Verify and publish crates

From a clean Linux checkout with Rust `1.100.0`, [development prerequisites](DEVELOPMENT.md), and `io_uring` registered-buffer support:

```sh
sh scripts/check.sh
sh scripts/check-release.sh
```

`check-release.sh` builds `usb4-rdma` docs (`-D warnings`), dry-runs `cargo publish` for all ten crates, and verifies each `.crate` archive's git revision, README, license, `include/usb4_rpc.h`, and `Cargo.lock`.

For a new release, tag the verified commit, stage the bundle in a GitHub draft, and publish all ten crates.

```sh
cargo login --registry crates-io && cargo publish --workspace --locked --all-features --registry crates-io
```

If publication stops, retry with `--exclude <crate>` for each crate already indexed.

Smoke-test the published CLI and SDK in a temporary directory:

```sh
(
    set -eu
    install_dir=$(mktemp -d)
    trap 'rm -rf -- "$install_dir"' EXIT
    cd "$install_dir"
    cargo install --registry crates-io --version '=0.1.3' --locked --root "$install_dir" usb4-rdma-ctl
    test "$("$install_dir/bin/usb4-rdmad" --version)" = 'usb4-rdmad 0.1.3'
    test "$("$install_dir/bin/usb4-rdma-ctl" --version)" = 'usb4-rdma-ctl 0.1.3'

    cargo new --vcs none sdk-smoke
    cd sdk-smoke
    cargo add 'usb4-rdma@=0.1.3' --registry crates-io
    cat > src/main.rs <<'RS'
use usb4_rdma::{AccessFlags, Context, Result};

fn main() -> Result<()> {
    let context = Context::open_default()?;
    let domain = context.alloc_pd();
    let memory = domain.alloc_mr(4096, AccessFlags::LOCAL_WRITE)?;
    memory.write_bytes(0, b"USB4 RDMA smoke test")?;
    Ok(())
}
RS
    cargo check --locked
)
```

## Build Linux release bundle

With the same prerequisites plus the [reference MPI stack](MPI.md#build-from-source):

```sh
sh scripts/check.sh
./scripts/release-linux.sh ../release-bundle
(cd ../release-bundle && sha256sum -c usb4-rdma-linux-x86_64.tar.gz.sha256)
```
