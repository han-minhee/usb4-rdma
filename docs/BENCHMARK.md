# Benchmarks

## 1. Host RDMA vs. 10 GbE TCP

With the fabric running (`usb4-rdma-ctl serve` / `serve -n 1`), run the built-in benchmark pair directly:

```sh
# Node 1 (peer)
usb4-rdma-ctl bench server --once

# Node 0 (initiator)
usb4-rdma-ctl bench client -p <node1-ip>
```

Both subcommands auto-detect the local daemon socket (`--socket` / alias `--rdma-socket` overrides it), `--peer` defaults to port `19400`, `--inflight <1..32>` pipelines RDMA bandwidth ops, and size flags accept `K`/`M`/`G` suffixes (`--lat-sizes 64,4K,64K --bw-total-bytes 64M`).

For automated multi-cable provisioning and Ethernet vs. USB4 sweeps over SSH, use `scripts/bench-usb4-vs-eth.py` (`--artifacts-dir` defaults to `target/release`):

```sh
python3 scripts/bench-usb4-vs-eth.py preflight --host-a <node0> --host-b <node1>

python3 scripts/bench-usb4-vs-eth.py run \
  --host-a <node0> --host-b <node1> --eth-b <node1-eth-ip> \
  --services-a <svcA0>,<svcA1> --services-b <svcB0>,<svcB1> \
  --backend usb4-busy-poll --streams-per-cable 2 \
  --queue-depth 128 --bw-total-bytes 536870912 \
  --lat-iters 300 --warmup 30 --output results-dual.json
```

### Raw character-device ceiling (`stream-roofline.c`)

Test `/dev/tbstream*` directly (`send`, `recv`, `duplex`, `ping`, `pong`; pass `--busy-poll` for `busy_poll=1`):

```sh
cc -O3 -std=c11 -pthread -Wall -Wextra -Werror benchmarks/stream-roofline.c -o stream-roofline
./stream-roofline "$DEVICE" recv "$READY" "$GO" 2048 262144  # start GO on receiver first
./stream-roofline "$DEVICE" send "$READY" "$GO" 2048 262144
```

### Extended suites & plugin harnesses

- **Extended `bench client` suites**: `--suite send-bw` (two-sided goodput), `--suite mixed` (concurrent bulk `RDMA_WRITE` + latency with `--mixed-bulk-size`, `--mixed-lat-sizes`), `--suite idle-wake` (sleep `--idle-ms` + `eventfd` wakeup), and `--suite verify` (boundary tags/CRCs, unaligned offsets, and ordered `RDMA_WRITE_WITH_IMM`).
- **`benchmarks/net-v12.py`**: Benchmarks `ncclNetPlugin_v12` latency, unidirectional, and full-duplex bandwidth (`--self-test` runs locally against emulated daemons).
- **`scripts/bench-matrix.py`**: Runs the full verification/benchmark matrix locally (`--emulated`, optional `--emulated-links 2`) or across two hosts.

### GGML RPC

Run `benchmarks/rpc-stream.py` against each peer's daemon socket and `libusb4_rpc.so`. Start the server with `--handle PATH`, copy its 20-byte handle to the client, pass matching `--cell BYTES,IDLE_MS` and `--rounds`, and verify checksums alongside `usb4-rdma-ctl monitor --links` deltas (`USB4_RPC_PIPELINE_SEND=0` disables the default two `8 MiB` send windows).

## 2. Open MPI and RCCL collectives

```sh
# Open MPI smoke (2 nodes, 1 rank/node)
mpicc -O2 -Wall -Werror benchmarks/mpi-smoke.c -o /tmp/u4rd-mpi-smoke
mpirun -np 2 --hostfile hosts --map-by ppr:1:node /tmp/u4rd-mpi-smoke

# PyTorch ROCm RCCL collectives
export LD_LIBRARY_PATH=/opt/usb4-rdma/lib:/opt/rocm/lib:/opt/rocm/lib64
export NCCL_NET=Usb4Rdma NCCL_NET_PLUGIN=usb4 NCCL_NET_GDR_LEVEL=LOC
export NCCL_BUFFSIZE=16777216 NCCL_MIN_NCHANNELS=4 USB4_RDMA_SPEED_MBPS=80000
torchrun --nnodes=2 --nproc_per_node=1 --node_rank=<0|1> \
  --master_addr=<node0-ip> --master_port=29611 scripts/bench-rocm-rccl.py
```

For Ethernet controls, set `NCCL_NET=Socket NCCL_NET_PLUGIN=none NCCL_SOCKET_IFNAME=<iface>`. For native MPI latency/bandwidth, follow [docs/MPI.md](MPI.md) and run `mpi-qualify --bench`.

## 3. Dual-GPU llama.cpp serving

Build [upstream llama.cpp](https://github.com/ggml-org/llama.cpp) at the benchmark receipt revision on both Radeon hosts:

```sh
cmake -S "$LLAMA_CPP" -B "$BUILD" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH=/opt/rocm -DCMAKE_HIP_COMPILER=/opt/rocm/llvm/bin/clang++ \
  -DGGML_HIP=ON -DAMDGPU_TARGETS=gfx1151 -DGGML_RPC=ON -DGGML_RPC_RDMA=OFF
cmake --build "$BUILD" --target llama-server ggml-rpc-server
```

For the TCP baseline, run `ggml-rpc-server -H "$PEER_IP" -p 50052` on Host B and `llama-server` on Host A:

```sh
"$BUILD/bin/llama-server" --model "$MODEL_GGUF" \
  --host 127.0.0.1 --port 8080 -ngl 999 -c 32768 -np 1 \
  -b 2048 -ub 256 -t 8 -tb 8 -fa on -ctk q8_0 -ctv q8_0 \
  --cache-ram 0 --ctx-checkpoints 0 --no-ui -lv 4 \
  --rpc "$PEER_IP:50052" --split-mode layer --tensor-split 1,1

python3 benchmarks/llama-serving.py --url http://127.0.0.1:8080 \
  --prompt-tokens 512 30720 --concurrency 1 --repeats 3 > llama-serving.json
```

For USB4, apply [adapters/llama-rpc/](../adapters/llama-rpc/README.md) to a second checkout, build with `-DCMAKE_LIBRARY_PATH="$U4RD_LIB"`, start the fabric with 2 streams/cable (`--backend usb4-busy-poll`), set `GGML_RPC_USB4=1` and `LD_LIBRARY_PATH="$U4RD_LIB:$LD_LIBRARY_PATH"` on both hosts, and repeat the run.

## 4. Two-host TP=2 inference (vLLM and SGLang)

Use [adapters/vllm/](../adapters/vllm/README.md) or [adapters/sglang/](../adapters/sglang/README.md) (`env.sh` / `launch.py`). Both require `--disable-custom-all-reduce` so TP=2 collectives traverse RCCL/NCCL over `usb4-rdma`.

```sh
sglang serve --model-path "$MODEL_PATH" --served-model-name "$MODEL" \
  --tp-size 2 --nnodes 2 --node-rank "$NODE_RANK" --dist-init-addr "$RENDEZVOUS" \
  --disable-custom-all-reduce --host 127.0.0.1 --port 30000

python3 benchmarks/gemma-inference.py --url http://127.0.0.1:30000 \
  --model "$MODEL" --revision "$REVISION" --transport Usb4Rdma --output gemma-usb4.json
```

## Operational hygiene

- Stop `usb4-rdma-ctl` with `SIGTERM`/`SIGINT` (never `SIGKILL`) so the kernel USB4 driver deactivates hops cleanly.
- Run client containers under the daemon's UID (`--user $(id -u):$(id -g)`) to satisfy `SO_PEERCRED` checks.
