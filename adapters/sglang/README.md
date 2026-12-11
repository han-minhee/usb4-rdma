# SGLang over USB4 RDMA (`usb4-nccl-net`)

Run SGLang (TP=2 / EP=2) on two GPU hosts with `usb4-rdmad` and the `Usb4Rdma` NCCL/RCCL Net v12 plugin.

## 1. Build and stage the plugin

For ROCm:

```sh
cargo build --locked --release -p usb4-nccl-net --no-default-features --features rocm
cp target/release/libusb4_net.so target/release/librccl-net-usb4.so
```

For CUDA, build with `--no-default-features --features cuda` and copy to `libnccl-net-usb4.so`.

## 2. Launch with environment validation

The [environment script](env.sh) selects the plugin, sets a 16 MiB buffer, and requests at least four channels. The [launcher](launch.py) passes `--disable-custom-all-reduce` to route collectives through the plugin.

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

Use `--dry-run --check-env` to check the socket, plugin, and command before loading weights. When running `usb4-rdmad --oob-iface usb4-oob0` without an external control-plane NIC, pass `--oob-iface usb4-oob0` to `launch.py` to auto-bind `GLOO_SOCKET_IFNAME`, `NCCL_SOCKET_IFNAME`, and `--dist-init-addr` onto `10.254.0.0/24`.
