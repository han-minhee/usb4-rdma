# Release

Version `0.1.0` uses wire protocol and daemon IPC v2 ([crate list](../crates/README.md)).

## Install the Linux bundle

Build from the [tagged source](QUICKSTART.md#1-install) until the release is published. After publication, download `usb4-rdma-linux-x86_64.tar.gz` and its `.sha256` from the [GitHub release](https://github.com/han-minhee/usb4-rdma/releases). The bundle requires glibc 2.34+ and physical USB4 requires the kernel configuration in the quickstart.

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

Tag `v0.1.0`, upload the bundle, and publish all ten crates:

```sh
cargo login --registry crates-io && cargo publish --workspace --locked --all-features --registry crates-io
```

If interrupted, re-run with `--exclude <crate>` for any crates already indexed on crates.io.

Verify both published crates in a temporary directory:

```sh
(
    set -eu
    install_dir=$(mktemp -d)
    trap 'rm -rf -- "$install_dir"' EXIT
    cd "$install_dir"
    cargo install --registry crates-io --version '=0.1.0' --locked --root "$install_dir" usb4-rdma-ctl
    test "$("$install_dir/bin/usb4-rdmad" --version)" = 'usb4-rdmad 0.1.0'
    test "$("$install_dir/bin/usb4-rdma-ctl" --version)" = 'usb4-rdma-ctl 0.1.0'

    cargo new --vcs none sdk-smoke
    cd sdk-smoke
    cargo add 'usb4-rdma@=0.1.0' --registry crates-io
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
