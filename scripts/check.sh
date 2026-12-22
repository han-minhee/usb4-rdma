#!/usr/bin/env sh
set -eu

ROOT="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$ROOT"

# Ensure no Git symlinks break Windows packaging and copied files stay in sync.
if git ls-files -s | grep -q '^120000 '; then
    echo "error: repository must not contain Git symlinks (mode 120000)" >&2
    exit 1
fi
for lic in crates/*/LICENSE; do
    if ! cmp -s LICENSE "$lic"; then
        echo "error: $lic differs from root LICENSE" >&2
        exit 1
    fi
done
if ! cmp -s include/usb4_rpc.h crates/usb4-llama-rpc/include/usb4_rpc.h; then
    echo "error: crates/usb4-llama-rpc/include/usb4_rpc.h differs from include/usb4_rpc.h" >&2
    exit 1
fi

OS="$(uname -s)"
if [ "$OS" = "Darwin" ]; then
    cargo fmt --all --check
    cargo check --locked --workspace --exclude usb4-nccl-net --exclude usb4-ofi-provider
    cargo clippy --locked --workspace --exclude usb4-nccl-net --exclude usb4-ofi-provider --all-targets -- -D warnings
    cargo test --locked --workspace --exclude usb4-nccl-net --exclude usb4-ofi-provider
    cargo run --locked -p usb4-rdma-core --example rdma_write_read
    cargo run --locked -p usb4-rdma-core --example ring_allreduce
    exit 0
fi

if [ "$OS" != "Linux" ]; then
    echo "error: usb4-rdma workspace checks require Linux or macOS" >&2
    exit 1
fi

cargo fmt --all --check
cargo check --locked --workspace
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo build --locked --workspace --all-features
sh scripts/test-plugins.sh
sh adapters/ofi/test-rma.sh
python3 adapters/net/test-host.py
cargo run --locked -p usb4-rdma-core --example rdma_write_read
cargo run --locked -p usb4-rdma-core --example ring_allreduce

if command -v shellcheck >/dev/null 2>&1; then
    shellcheck -x scripts/*.sh adapters/*/*.sh
fi
