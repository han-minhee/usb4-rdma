# Qualification and follow-up

- Test single- and dual-cable USB4STREAM on hardware. Record throughput by direction, payload counters, CPU cost, and small-message tail latency.
- Qualify macOS Thunderbolt RDMA (`rdma_ctl enable` on Apple Silicon Thunderbolt 5 links) and physical Linux ↔ macOS USB4-IP cable links (`thunderbolt-net` ↔ macOS `Thunderbolt Bridge`).
- Qualify each native OFI consumer release for host messages, tagged operations, and single-iovec RMA. Test MPI windows, atomics, and accelerator-aware OFI separately.
- Run CUDA NCCL v12 and ROCm RCCL v12 collectives on their vendor runtimes. Test Level Zero staging and coherent UMA on the intended allocations.
- Measure concurrent tensor loads and decode-sized requests with the pinned llama.cpp fixture. Record revision, backend, and link counters.
- Direct GPU DMA needs a USB4STREAM driver contract for memory registration and synchronization.
