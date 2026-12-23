#!/usr/bin/env bash
set -euo pipefail
umask 022

if [[ $# != 1 ]]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
    echo "error: the release bundle requires x86-64 Linux" >&2
    exit 1
fi

mkdir -p -- "$1"
output=$(cd -- "$1" && pwd)
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

if [[ -n $(git status --porcelain) ]]; then
    echo "error: build the release from a clean checkout" >&2
    exit 1
fi
name=usb4-rdma-linux-x86_64
archive=$name.tar.gz
if [[ -e $output/$archive || -e $output/$archive.sha256 ]]; then
    echo "error: release files already exist in $output" >&2
    exit 1
fi
revision=$(git rev-parse HEAD)
epoch=$(git log -1 --format=%ct "$revision")
work=$(mktemp -d "$output/.$name.XXXXXX")
trap 'rm -rf -- "$work"' EXIT

mkdir -p -- "${CARGO_TARGET_DIR:-target}"
CARGO_TARGET_DIR=$(cd -- "${CARGO_TARGET_DIR:-target}" && pwd)
export CARGO_TARGET_DIR
# Keep checkout and dependency-cache paths out of embedded Rust source locations.
cargo_home=$(cd -- "${CARGO_HOME:-$HOME/.cargo}" && pwd -P)
if [[ ! -v CARGO_ENCODED_RUSTFLAGS ]]; then
    CARGO_ENCODED_RUSTFLAGS=${RUSTFLAGS:-}
    CARGO_ENCODED_RUSTFLAGS=${CARGO_ENCODED_RUSTFLAGS// /$'\x1f'}
fi
for mapping in "$root=usb4-rdma" "$cargo_home=cargo" "$CARGO_TARGET_DIR=target" "$work=build"; do
    CARGO_ENCODED_RUSTFLAGS+="${CARGO_ENCODED_RUSTFLAGS:+$'\x1f'}--remap-path-prefix=$mapping"
done
export CARGO_ENCODED_RUSTFLAGS
cargo build --locked --release --workspace --all-features
U4RD_PROFILE=release sh scripts/test-plugins.sh
cargo build --locked --release -p usb4-nccl-net --no-default-features --features cuda --target-dir "$work/cuda"
cargo build --locked --release -p usb4-nccl-net --no-default-features --features rocm --target-dir "$work/rocm"
make -C adapters/ofi
sh adapters/ofi/test.sh --idle-check
sh adapters/ofi/test.sh --correctness

bundle=$work/$name
mkdir -p "$bundle"/{bin,lib}
git archive "$revision" -- README.md CHANGELOG.md LICENSE NOTICE TRADEMARKS.md CONTRIBUTING.md SECURITY.md crates/README.md \
    include docs examples crates/usb4-rdma/examples/round_trip.rs benchmarks adapters/launch_common.py adapters/llama-rpc adapters/vllm adapters/sglang \
    scripts/bench-usb4-vs-eth.py scripts/bench-rocm-rccl.py |
    tar -xf - -C "$bundle"
cp "$CARGO_TARGET_DIR"/release/{usb4-rdmad,usb4-rdma-ctl} "$bundle/bin/"
cp "$CARGO_TARGET_DIR"/release/lib{usb4-fi,usb4_rpc}.so "$bundle/lib/"
cp "$work/cuda/release/libusb4_net.so" "$bundle/lib/libnccl-net-usb4.so"
cp "$work/rocm/release/libusb4_net.so" "$bundle/lib/librccl-net-usb4.so"
printf '%s\n' "$revision" > "$bundle/SOURCE_REVISION"
python3 scripts/bundle-licenses.py --target x86_64-unknown-linux-gnu --output "$bundle/licenses"

(
    cd "$bundle"
    find . \( -type f -o -type l \) -print0 | sort -z | xargs -0 sha256sum > "$work/SHA256SUMS"
    mv "$work/SHA256SUMS" .
    sha256sum --check --strict --quiet SHA256SUMS
)
(
    cd "$work"
    tar --sort=name --mtime="@$epoch" --owner=0 --group=0 --numeric-owner -cf - "$name" |
        gzip -n > "$archive"
    sha256sum "$archive" > "$archive.sha256"
    sha256sum --check --strict "$archive.sha256"
)
mv -- "$work/$archive" "$work/$archive.sha256" "$output/"
