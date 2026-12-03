# Benchmarks

## 1. Host RDMA vs. 10 GbE TCP

`scripts/bench-usb4-vs-eth.py` runs `usb4-rdma-ctl bench` across latency (`rdma_write`, `rdma_read`, `rdma_send_recv`, `tcp_pingpong`), bandwidth (`rdma_write_uni`, `rdma_read_uni`, `rdma_duplex`, `tcp_uni`, `tcp_duplex`), and 2-node `f32` SUM AllReduce with CRC32 verification and daemon link-counter checks (`--artifacts-dir` defaults to `target/release`).

```sh
# Preflight
python3 scripts/bench-usb4-vs-eth.py preflight --host-a <node0> --host-b <node1>

# Dual-cable bonded 4-stream busy-poll comparison
python3 scripts/bench-usb4-vs-eth.py run \
  --host-a <node0> --host-b <node1> --eth-b <node1-eth-ip> \
  --services-a <svcA0>,<svcA1> --services-b <svcB0>,<svcB1> \
  --backend usb4-busy-poll --streams-per-cable 2 \
  --queue-depth 128 --bw-total-bytes 536870912 \
  --lat-iters 300 --warmup 30 --output results-dual.json
```

Use `--backend usb4` (readiness polling), `--backend uring` (`throttling=0`), or `--fresh-endpoints` as needed. When invoking `usb4-rdma-ctl bench` directly, `--rdma-socket` (alias `--socket`) defaults to `$USB4_RDMA_SOCKET`, `--peer` defaults to port `19400`, and size flags accept `K`/`M`/`G` binary suffixes (for example `--lat-sizes 64,4K,64K --bw-total-bytes 64M`).

### Raw character-device ceiling (`stream-roofline.c`)

Run directly against dedicated `/dev/tbstream*` endpoints (use `--busy-poll` with `busy_poll=1` endpoints; replace `recv`/`send` with `pong`/`ping` for half-RTT):

```sh
cc -O3 -std=c11 -Wall -Wextra -Werror benchmarks/stream-roofline.c -o stream-roofline
./stream-roofline "$DEVICE" recv "$READY" "$GO" 2048 262144  # start GO on receiver first
./stream-roofline "$DEVICE" send "$READY" "$GO" 2048 262144
```

### GGML RPC

For the GGML RPC byte stream, use `benchmarks/rpc-stream.py` with each peer's local daemon socket and matching `libusb4_rpc.so`. Start the server with `--handle PATH`, copy its 20-byte handle to the client, and pass matching `--cell BYTES,IDLE_MS` and `--rounds` arguments. Verify checksum-clean RTT and throughput alongside `usb4-rdma-ctl monitor --links` deltas (set `USB4_RPC_PIPELINE_SEND=1` on both peers to pipeline two `8 MiB` send windows).

## 2. Open MPI and RCCL collectives

```sh
# Open MPI smoke (2 nodes, 1 rank/node)
mpicc -O2 -Wall -Werror benchmarks/mpi-smoke.c -o /tmp/u4rd-mpi-smoke
mpirun -np 2 --hostfile hosts --map-by ppr:1:node /tmp/u4rd-mpi-smoke

# PyTorch ROCm RCCL collectives
export LD_LIBRARY_PATH=/opt/usb4-rdma/lib:/opt/rocm/lib:/opt/rocm/lib64
export NCCL_NET=Usb4Rdma NCCL_NET_PLUGIN=usb4 NCCL_NET_GDR_LEVEL=LOC
export USB4_RDMA_SOCKET=/run/usb4-rdma/node.sock USB4_RDMA_SPEED_MBPS=80000
torchrun --nnodes=2 --nproc_per_node=1 --node_rank=<0|1> \
  --master_addr=<node0-ip> --master_port=29611 scripts/bench-rocm-rccl.py
```

For Ethernet TCP controls, set `NCCL_NET=Socket NCCL_NET_PLUGIN=none NCCL_SOCKET_IFNAME=<iface>`.

For native MPI latency and bandwidth, follow the [Open MPI setup](MPI.md). Pass `-np 2 --map-by ppr:1:node` and the same OFI settings to `mpirun`, then invoke `mpi-qualify --bench`.

## 3. Stock llama.cpp serving

Build an unmodified [upstream llama.cpp checkout](https://github.com/ggml-org/llama.cpp) at the revision in the benchmark receipt. Build both targets on the two Radeon hosts.

```sh
cmake -S "$LLAMA_CPP" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH=/opt/rocm -DCMAKE_HIP_COMPILER=/opt/rocm/llvm/bin/clang++ \
  -DGGML_HIP=ON -DAMDGPU_TARGETS=gfx1151 -DGGML_RPC=ON -DGGML_RPC_RDMA=OFF
cmake --build "$BUILD" --target llama-server ggml-rpc-server
```

For the two-GPU TCP run, start the upstream worker on the second host's private Ethernet interface. For the single-GPU run, omit `--rpc`, `--split-mode`, and `--tensor-split` from the HTTP server command.

```sh
"$BUILD/bin/ggml-rpc-server" -H "$PEER_IP" -p 50052

"$BUILD/bin/llama-server" --model "$MODEL_GGUF" \
  --host 127.0.0.1 --port 8080 -ngl 999 -c 8192 -np 4 \
  -b 2048 -ub 256 -t 8 -tb 8 -fa on -ctk f16 -ctv f16 \
  --cache-ram 0 --ctx-checkpoints 0 --no-ui \
  --rpc "$PEER_IP:50052" --split-mode layer --tensor-split 1,1

python3 benchmarks/llama-serving.py --url http://127.0.0.1:8080 > llama-serving.json
```

The driver sends fixed-length synthetic token prompts to the streaming HTTP `/completion` endpoint with prompt reuse disabled. It measures time to the first generated token at the client, records the server's prefill and decode rates, and divides the burst's output tokens by its wall time for aggregate throughput. Stock Linux RPC uses TCP in this setup. Use the [GGML RPC byte-stream benchmark](#ggml-rpc) to measure the USB4 transport adapter.

## 4. Two-host TP=2 inference (SGLang)

Start SGLang (`NODE_RANK=0` and `1`) with `--disable-custom-all-reduce` and the same `NCCL_NET=Usb4Rdma` environment:

```sh
sglang serve --model-path "$MODEL_PATH" --served-model-name "$MODEL" \
  --tp-size 2 --nnodes 2 --node-rank "$NODE_RANK" --dist-init-addr "$RENDEZVOUS" \
  --disable-custom-all-reduce --host 127.0.0.1 --port 30000

python3 benchmarks/gemma-inference.py --url http://127.0.0.1:30000 \
  --model "$MODEL" --revision "$REVISION" --transport Usb4Rdma --output gemma-usb4.json
```

## Operational hygiene

- Stop `usb4-rdma-ctl` cleanly (`SIGTERM`/`SIGINT`) rather than `SIGKILL` while `/dev/tbstream*` handles are open so the kernel USB4 driver deactivates hops cleanly.
- Run containers under the daemon's UID (`--user $(id -u):$(id -g)`) because IPC enforces `SO_PEERCRED` same-UID checks.
