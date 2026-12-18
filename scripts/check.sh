#!/usr/bin/env sh
set -eu

ROOT="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$ROOT"

OS="$(uname -s)"
if [ "$OS" = "Darwin" ]; then
    cargo fmt --all -- --check
    cargo check --locked -p usb4-proto -p usb4-stream-hal -p usb4-sim -p usb4-rdma-core -p usb4-rdma -p usb4-rdma-ctl -p usb4-llama-rpc -p usb4-gpu-staging
    cargo clippy --locked -p usb4-proto -p usb4-stream-hal -p usb4-sim -p usb4-rdma-core -p usb4-rdma -p usb4-rdma-ctl -p usb4-llama-rpc -p usb4-gpu-staging --all-targets -- -D warnings
    cargo test --locked -p usb4-proto -p usb4-stream-hal -p usb4-sim -p usb4-rdma-core -p usb4-rdma -p usb4-rdma-ctl -p usb4-llama-rpc -p usb4-gpu-staging
    cargo run --locked -p usb4-rdma-core --example rdma_write_read
    cargo run --locked -p usb4-rdma-core --example ring_allreduce
    exit 0
fi

if [ "$OS" != "Linux" ]; then
    echo "error: usb4-rdma workspace checks require Linux or macOS" >&2
    exit 1
fi

cargo fmt --all -- --check
cargo check --locked --workspace
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo build --locked --workspace --all-features
sh scripts/test-plugins.sh
sh adapters/ofi/test-rma.sh
python3 adapters/net/test-host.py
cargo run --locked -p usb4-rdma-core --example rdma_write_read
cargo run --locked -p usb4-rdma-core --example ring_allreduce
