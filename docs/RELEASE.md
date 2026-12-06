# Release

Version `0.1.0` uses wire protocol and daemon IPC v2 ([crate list](../crates/README.md)).

## Install the Linux bundle

Download the x86-64 tarball and its `.sha256` file from the same [GitHub release](https://github.com/han-minhee/usb4-rdma/releases).
The prebuilt bundle requires glibc 2.34 or later. Physical USB4 operation needs
the kernel support listed in the [two-host setup guide](QUICKSTART.md).

```sh
sha256sum -c usb4-rdma-linux-x86_64.tar.gz.sha256
tar -xzf usb4-rdma-linux-x86_64.tar.gz
(cd usb4-rdma-linux-x86_64 && sha256sum -c SHA256SUMS)
export PATH="$PWD/usb4-rdma-linux-x86_64/bin:$PATH"
usb4-rdma-ctl --version
```

The bundle also contains the [Open MPI provider](MPI.md#use-the-release-provider),
NCCL and RCCL plugins, the `ggml-rpc` library and RPC C header, and launchers
for vLLM, SGLang, and llama.cpp. The OFI provider needs libfabric 2.7.0 or later
at runtime. The GPU plugins need the matching CUDA or ROCm runtime when used
with GPU buffers.

## Verify and publish crates

Run the preflight from the root of a clean Linux checkout with working
symlinks, Rust `1.100.0`, and the [development prerequisites](DEVELOPMENT.md).
The workspace tests require Linux to permit `io_uring` with registered buffers.
The release check builds the public SDK docs and dry-runs publication for
all ten packages. It verifies each archive's source revision, README, and
license, plus the RPC C header and the CLI lockfile.

```sh
sh scripts/check.sh
sh scripts/check-release.sh
```

After preflight passes, push an annotated `v0.1.0` tag for the verified
revision. Update the GitHub release draft with the bundle and checksum, then
publish all ten packages from the same revision. Enter a crates.io token with
permission to create new crates when `cargo login` prompts for it.

```sh
cargo login --registry crates-io && cargo publish --workspace --locked --all-features --registry crates-io
```

If publishing is interrupted, check which `0.1.0` versions reached the crates.io
index. If any crates still need publishing, retry with an `--exclude <crate>`
for each already indexed `0.1.0` crate.

Once all ten packages are indexed, install the CLI and compile a fresh SDK
consumer from crates.io.

```sh
(
    set -eu
    install_dir=$(mktemp -d)
    trap 'rm -rf -- "$install_dir"' EXIT
    cd "$install_dir"
    cargo install --registry crates-io --version '=0.1.0' --locked --root "$install_dir" usb4-rdma-ctl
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

Download the draft assets into a clean directory and follow the bundle install
steps. Compare `SOURCE_REVISION` inside the extracted directory with the
commit that `v0.1.0` points to. Publish the draft after both install paths pass.

## Build Linux release bundle

Use the same clean x86-64 Linux checkout and development prerequisites as the
crate preflight, plus the [reference MPI stack](MPI.md#build-from-source).
Build into a new directory outside the checkout.

```sh
sh scripts/check.sh
./scripts/release-linux.sh ../release-bundle
(cd ../release-bundle && sha256sum -c usb4-rdma-linux-x86_64.tar.gz.sha256)
```
