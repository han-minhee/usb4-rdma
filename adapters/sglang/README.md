# SGLang over USB4 RDMA (`usb4-nccl-net`)

Run distributed SGLang (`TP=2` / `EP=2`) across two GPU hosts connected via `usb4-rdma-ctl` using the `Usb4Rdma` NCCL/RCCL Net v12 plugin.

## 1. Build and stage the plugin

For ROCm:

```sh
cargo build --locked --release -p usb4-nccl-net --no-default-features --features rocm
cp target/release/libusb4_net.so target/release/librccl-net-usb4.so
```

For CUDA, build with `--no-default-features --features cuda` and copy to `libnccl-net-usb4.so`.

## 2. Launch with environment validation

`adapters/sglang/env.sh` and `adapters/sglang/launch.py` export `NCCL_NET=Usb4Rdma`, `NCCL_NET_PLUGIN=usb4`, `NCCL_NET_GDR_LEVEL=LOC`, `NCCL_BUFFSIZE=16777216` (matching the dual-slot `16 MiB` GPU `StagePool`), and `NCCL_MIN_NCHANNELS=4`, and pass `--disable-custom-all-reduce` so TP/EP collectives traverse `usb4-rdma`:

```sh
export USB4_RDMA_SOCKET=/run/usb4-rdma/node.sock
export U4RD_LIB="$PWD/target/release"
. adapters/sglang/env.sh

python3 adapters/sglang/launch.py \
  --backend rocm \
  --model "$MODEL_PATH" \
  --tp 2 --nnodes 2 --node-rank "$NODE_RANK" \
  --master-addr "$MASTER_IP" --master-port 29500 \
  --check-env -- --host 127.0.0.1 --port 30000
```

Add `--dry-run` with `--check-env` to verify the resolved socket, plugin shared library, and command line before launching weights.
